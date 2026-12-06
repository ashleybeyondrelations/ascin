"""Exercise registered activation through the native Linux supervisor on disposable data."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

project = Path(__file__).resolve().parents[1]
source = project
sys.path[:0] = [str(source / "src"), str(source / "examples")]
from host_journal import durable_json, read_json
from launcher_bundle import component_source
from host_launcher import Launcher, Systemd, checksum, manifest_checksum
from receiver import cycle
from migration_snapshot import backup_database


def build_fixtures(out):
    fixture = out / "source"
    fixture.mkdir()
    for name in ("Cargo.toml", "Cargo.lock", "tools.json"):
        shutil.copy2(source / name, fixture / name)
    shutil.copytree(source / "src", fixture / "src")
    shutil.copytree(source / "flow", fixture / "flow", ignore=shutil.ignore_patterns("__pycache__"))
    target = out / "target"

    def build(name):
        subprocess.run(["cargo", "build", "--locked", "--offline", "--manifest-path",
                        fixture / "Cargo.toml", "--target-dir", target], check=True)
        return Path(shutil.copy2(target / "debug/ascin", out / name))

    store = fixture / "src/store.rs"
    text = store.read_text()
    match = re.search(r"const MIGRATIONS: \[.+; (\d+)\] = \[", text)
    schema = int(match[1])
    # Enroll the future table in both the rehearsal binary and the installed launcher.
    inventory = fixture / "src/migration_snapshot.py"
    marker = "_CATEGORIES = (\n"
    catalogue = inventory.read_text()
    assert catalogue.count(marker) == 1
    inventory.write_text(catalogue.replace(marker, marker +
        f'    ("fixture_epoch", "SELECT * FROM fixture_epoch ORDER BY id", ("id",), {schema + 1}),\n'))
    before = build("first")
    authoring = fixture / "src/authoring.rs"
    text = authoring.read_text()
    marker = '"files":raw.split_terminator'
    assert text.count(marker) == 1
    authoring.write_text(text.replace(marker, '"fixture_revision":2,"files":raw.split_terminator'))
    compatible = build("compatible")
    text = store.read_text()
    marker = "];\n\npub fn migration_names"
    assert text.count(marker) == 1
    migration = f'    ("fixture.v{schema + 1}", "CREATE TABLE fixture_epoch(id INTEGER PRIMARY KEY); PRAGMA user_version={schema + 1};"),\n'
    store.write_text(text[:match.start(1)] + str(schema + 1)
                     + text[match.end(1):].replace(marker, migration + marker))
    incompatible = build("incompatible")
    return before, compatible, incompatible, schema, inventory


def wait(predicate, seconds=30):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            value = predicate()
            if value:
                return value
        except (URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(.07)
    raise AssertionError("timed out waiting for fixture condition")

def scenario(root, fixtures):
    binary, compatible, incompatible, schema, inventory = fixtures
    repo, base = root/"repository", root/"datasets/current"
    repo.mkdir(parents=True)
    for directory in (base/"artifacts", root/"artifacts", root/"releases", root/"approvals", root/"launcher", root/"bootstrap", root/"bin"):
        directory.mkdir(parents=True,exist_ok=True)
    subprocess.run(["git","init","-qb","main",repo],check=True)
    (repo/"README.md").write_text("fixture\n")
    subprocess.run(["git","-C",repo,"add","README.md"],check=True)
    subprocess.run(["git","-C",repo,"-c","user.name=Fixture","-c","user.email=fixture@example.invalid",
                    "-c","commit.gpgsign=false","commit","-qm","fixture"],check=True)
    mirror = root / "second-repository"
    subprocess.run(["git", "clone", "--quiet", "--no-local", repo, mirror], check=True)
    for name in ("host_journal.py","host_launcher.py","rollout_host.py","release_check.py","migration_snapshot.py"):
        shutil.copy2(inventory if name == "migration_snapshot.py" else component_source(source/"src", name),root/"launcher"/name)
    for path in ("src/host_journal.py","src/launcher_bundle.py","host/launcher_bootstrap.py"):
        shutil.copy2(source/path,root/"bootstrap")
    # Faults are injected only into the disposable installed launcher package.
    host_driver = root/"launcher/rollout_host.py"
    body = host_driver.read_text()
    for line,point in (("                self.service.stop()\n                original", "after-stop"),
                       ("                    if directory != original:", "after-migration")):
        checkpoint = ("                " if point == "after-stop" else "                    ")
        injected = checkpoint+f'if (self.root / "{point}").exists():\n'+checkpoint+f'    (self.root / "{point}").unlink()\n'+checkpoint+'    os._exit(77)\n'
        if point=="after-stop":
            body=body.replace(line,"                self.service.stop()\n"+injected+"                original",1)
        else:
            body=body.replace(line,injected+line,1)
    host_driver.write_text(body)
    cargo = root/"bin/cargo"
    cargo.write_text('#!/bin/sh\n: > "$(dirname "$0")/started"\nwhile [ ! -f "$(dirname "$0")/finish" ]; do sleep .08; done\n')
    cargo.chmod(0o700)
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1",0)); port = sock.getsockname()[1]
    token=secrets.token_hex(32)
    address=f"http://127.0.0.1:{port}"
    unit=subprocess.check_output(["systemd-escape","--path","--template=ascin-hub@.service",root],text=True).strip()
    config=root/unit
    config.write_text((source/"host/ascin-hub@.service").read_text()+f'Environment="PATH={root}/bin:/usr/bin:/bin"\n')
    durable_json(root/"host.json",{"host_id":"fixture","hub_id":"stable-hub","repository":str(repo),"unit":unit,"port":port})
    durable_json(base/"dataset.json",{"hub_id":"stable-hub","dataset_id":"current"})
    (root/"service.token").write_text(token)
    private=root/"test-key"
    subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True)
    subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",root/"approval.pub"],check=True)

    def api(path, payload=None):
        request=Request(address+path,data=None if payload is None else json.dumps(payload).encode(),
                        method="GET" if payload is None else "PUT",
                        headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
        with urlopen(request,timeout=15) as response:
            return None if response.status == 204 else json.load(response)

    def submit(ident,tool,job="release",inputs=None):
        return api("/invocations/"+ident,{"job":job,"tool":tool,"input":inputs})

    def state(ident):
        return api("/invocations/"+ident)["state"]

    def finish(ident, expected="succeeded"):
        def completed():
            rec=api("/invocations/"+ident)
            return rec if rec["state"] not in ("queued","running","handoff") else None
        rec=wait(completed)
        if rec["state"] != expected:
            staged = root/"datasets"/(read_json(root/"journal.json")["selected"]["dataset_id"] if (root/"journal.json").exists() else "current")
            log=staged/"logs"/("call-"+ident+".log")
            if log.exists(): print(log.read_text()[-3000:],flush=True)
        assert rec["state"]==expected,rec
        return rec

    archive={}
    for name, artifact_path in (("alpha",binary),("beta",compatible),("gamma",incompatible)):
        staged = root/"staged"
        shutil.copy2(artifact_path,staged)
        archive[name]=checksum(staged)
        shutil.copy2(staged,base/"artifacts"/archive[name])
        staged.unlink()

    # Seed provenance for the fixture's prebuilt binaries, then use real publish, smoke and rehearsal actions.
    with subprocess.Popen([binary,repo,base],env=dict(os.environ,ASCIN_TOKEN=token,ASCIN_PORT=str(port),ASCIN_HOST_ROOT=str(root)),
                          stdout=subprocess.PIPE,text=True) as proc:
        try:
            assert proc.stdout.readline().strip()==address
            historical = api("/jobs/historical", {"receiver":"ascin.coordination", "job_type":"ascin.maintenance.v2"})
            historical_oid = historical["source_commits"]["coordination-source"]
            archive_dir = base / "rehearsal-inputs"
            archive_dir.mkdir(exist_ok=True)
            backup_database(base / "coordination.sqlite", archive_dir / "older.sqlite")
            subprocess.run(["git","-C",repo,"-c","user.name=Fixture","-c","user.email=fixture@example.invalid",
                            "-c","commit.gpgsign=false","commit","--allow-empty","-qm","release source"],check=True)
            subprocess.run(["git","-C",mirror,"pull","--quiet","--ff-only"],check=True)
            oid = subprocess.check_output(["git","-C",repo,"rev-parse","HEAD"],text=True).strip()
            retained_ref = f"refs/ascin/pins/{oid}"
            assert historical_oid != oid
            api("/jobs/maintenance",{"receiver":"ascin.coordination","job_type":"ascin.maintenance.v2"})
            api("/jobs/deploy",{"receiver":"ascin.coordination","job_type":"ascin.deployment.v1"})
            api("/jobs/release",{"receiver":"ascin.coordination","job_type":"ascin.release.v3"})
            api("/jobs/tester",{"receiver":"ascin.coordination","job_type":"ascin.release.v3"})
            api("/source-sets/two-checkouts", {
                role: {"branch": "refs/heads/main", "operations": ["read"], "repository": str(path)}
                for role, path in (("code", repo), ("mirror", mirror))})
            api("/chains/read-pair", {"steps": [{"receiver": "ascin.coordination", "job_type": "ascin.maintenance.v2",
                "tool": "source.read.v1", "input": {"path": "README.md"},
                "sources": {role: {"source_set": "two-checkouts", "role": role, "file": "README.md"}
                            for role in ("code", "mirror")}}]})
            api("/jobs/maintenance/chains/read-pair", {"chain": "read-pair", "input": {}})
            wait(lambda: api("/chain-runs/read-pair")["state"] == "succeeded")

        finally:
            proc.terminate();proc.wait(10)
    with closing(sqlite3.connect(base/"coordination.sqlite")) as db, db:
        db.execute("INSERT INTO calls(id,tool,job,state) VALUES ('tested','coordination.check.v1','maintenance','succeeded')")
        db.executemany("INSERT INTO calls(id,tool,job,state,artifact_sha256) VALUES (?,'coordination.build.v1','maintenance','succeeded',?)",
                       [("build-"+name, sha) for name,sha in archive.items()])
    records={}
    with subprocess.Popen([binary,repo,base],env=dict(os.environ,ASCIN_TOKEN=token,ASCIN_PORT=str(port),ASCIN_HOST_ROOT=str(root)),
                          stdout=subprocess.PIPE,text=True) as proc:
        try:
            assert proc.stdout.readline().strip()==address
            for name,declared_schema,compatible,migrations in (("alpha",schema,[],[]),("beta",schema,[schema],[]),("gamma",schema+1,[],[f"fixture.v{schema+1}"])):
                submit(name,"release.publish.v1",inputs={"check":"tested","build":"build-"+name,"target":"linux-x86_64",
                       "schema_version":declared_schema,"previous_release":None if name=="alpha" else "alpha",
                       "compatible_from_schemas":compatible,"migrations":migrations})
                finish(name)
                submit("test-"+name,"release.validate.v1","tester",{"release_id":name})
                finish("test-"+name)
                if name!="alpha":
                    submit("rehearse-"+name,"migration.rehearse.v1","tester",{"release_id":name})
                    evidence = finish("rehearse-"+name)["result"]["inventory"]["repository_pins"]
                    assert [str(repo), oid] in evidence and [str(mirror), oid] in evidence, evidence
                    if name == "beta":
                        submit("historical-rehearsal", "migration.rehearse.v1", "tester",
                               {"release_id": name, "snapshot": "older"})
                        older = finish("historical-rehearsal")["result"]["inventory"]["repository_pins"]
                        assert older == sorted([[str(repo), historical_oid], [str(repo), oid]]), older
                        subprocess.run(["git", "-C", mirror, "update-ref", "-d", retained_ref, oid], check=True)
                        try:
                            submit("missing-pin", "migration.rehearse.v1", "tester", {"release_id": name})
                            missing = finish("missing-pin", "failed")
                            assert f"missing or mismatched retained Git pin {mirror} {oid}" in missing["detail"], missing
                            assert subprocess.check_output(["git", "-C", repo, "rev-parse", retained_ref], text=True).strip() == oid
                        finally:
                            subprocess.run(["git", "-C", mirror, "update-ref", retained_ref, oid], check=True)

                records[name]=api("/releases/"+name)
                submit("stage-"+name,"release.stage.v1","deploy",{"publication":name})
                assert finish("stage-"+name)["result"]["release_evidence_sha256"]==manifest_checksum(records[name])
        finally:
            proc.terminate();proc.wait(10)

    def sign(ident,name,generation,dataset="current",deliver=False,**options):
        release=records[name]
        doc,sig=root/"approvals"/(ident+".json"),root/"approvals"/(ident+".sig")
        if deliver:
            doc,sig=root/"owner-request",root/"owner-signature"
        durable_json(doc,{"version":1,"action":"activate","transaction_id":ident,"host_id":"fixture",
                          "hub_id":"stable-hub","expected_generation":generation,"release_id":name,
                          "manifest_sha256":release["manifest_sha256"],"release_evidence_sha256":manifest_checksum(release),
                          "dataset_id":dataset,**options})
        subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",doc,"-out",sig],check=True)
        return doc,sig

    launcher, service=Launcher(root),Systemd(unit)
    subprocess.run(["systemctl","--user","link","--runtime",config],check=True)
    try:
        launcher.submit(*sign("enroll","alpha",0))
        submit("unsigned","release.activate.v1",inputs={"release_id":"beta"})
        finish("unsigned","failed")

        submit("active-timeout","coordination.check.v1","maintenance")
        wait(lambda:(root/"bin/started").exists())
        sign("timeout","beta",1,drain_seconds=1)
        submit("timeout","release.activate.v1",inputs={"release_id":"beta"})
        assert "deadline" in finish("timeout","failed")["detail"]
        assert launcher.journal()["selected"]["generation"] == 1
        (root/"bin/finish").touch()
        finish("active-timeout")
        (root/"bin/finish").unlink()
        (root/"bin/started").unlink()

        submit("late-check","coordination.check.v1","maintenance")
        wait(lambda:(root/"bin/started").exists())
        submit("queued-read","source.read.v1","maintenance",{"path":"README.md"})
        (root/"after-stop").touch()
        sign("switch","beta",1,drain_seconds=15)
        submit("switch","release.activate.v1",inputs={"release_id":"beta"})
        def gated():
            try:
                api("/jobs/drain-" + secrets.token_hex(4),{"receiver":"ascin.coordination","job_type":"ascin.maintenance.v2"})
            except HTTPError as error:
                assert error.code==503,error
                return True
        wait(gated)
        assert state("queued-read")=="queued"
        (root/"bin/finish").touch()
        wait(lambda:not (root/"after-stop").exists())
        assert launcher.journal()["transactions"]["switch"]["phase"]=="drained"
        assert service.pid()==0
        subprocess.run([source/"host/ascin-recover",root],check=True,stdout=subprocess.DEVNULL)
        switch=finish("switch")
        assert switch["result"]["target"]["generation"]==2
        assert switch["result"]["probe"]["receipt"]["state"]=="succeeded"
        late=finish("late-check")
        assert finish("queued-read")["result"]["content"]=="fixture\n"
        assert submit("switch","release.activate.v1",inputs={"release_id":"beta"})==switch
        submit("after-switch","source.read.v1","maintenance",{})
        newer_receipt = finish("after-switch")
        assert newer_receipt["result"]["fixture_revision"] == 2
        (root/"bin/finish").unlink()
        (root/"bin/started").unlink()
        submit("hold-for-rollback","coordination.check.v1","maintenance")
        wait(lambda:(root/"bin/started").exists())
        submit("accepted-before-rollback","source.read.v1","maintenance",{})
        assert state("accepted-before-rollback") == "queued"

        pinned=api("/jobs/maintenance")["source_commits"]["coordination-source"]
        accepted=submit("apply-before-rollback","source.apply.v1","maintenance",{"base":pinned,
            "patch":"--- a/README.md\n+++ b/README.md\n@@ -1 +1 @@\n-fixture\n+continued\n"})
        assert accepted["executable_sha256"]==archive["beta"]
        sign("rollback","alpha",2,action="rollback",drain_seconds=10)
        submit("rollback","release.activate.v1",inputs={"release_id":"alpha"})
        wait(gated)
        (root/"bin/finish").touch()
        rollback=finish("rollback")
        assert rollback["result"]["target"]["generation"]==3 and rollback["result"]["target"]["dataset_id"]=="current"
        assert finish("after-switch") == newer_receipt
        continued = finish("accepted-before-rollback")
        assert continued["result"]["files"] == ["README.md"]
        assert "fixture_revision" not in continued["result"]
        assert finish("apply-before-rollback")["executable_sha256"]==archive["beta"]

        peer = "/receivers/ascin.tool-peer"
        secret = secrets.token_hex(32)
        api(peer+"/credential",{"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
        api("/jobs/monitor",{"receiver":"ascin.tool-peer","job_type":"ascin.receiver.v1"})
        submit("late-remote","receiver.interval.v1","monitor",{"seconds":19})
        receiver_db = root / "peer.sqlite"
        cycle(address+peer,secret,repo,receiver_db,defer=True)
        assert state("late-remote") == "remote-running"
        (root/"after-migration").touch()
        doc,sig=sign("migrate","gamma",3,dataset="migrated",deliver=True,drain_seconds=10)
        submit("deliver-migration","release.deliver.v1","deploy",{"document":doc.read_text(),"signature":sig.read_bytes().hex()})
        wait(lambda:not (root/"after-migration").exists())
        assert service.pid()==0
        assert launcher.journal()["transactions"]["migrate"]["phase"]=="drained"
        migrated=root/"datasets/migrated/coordination.sqlite"
        with closing(sqlite3.connect(migrated.as_uri()+"?mode=ro",uri=True)) as db:
            assert db.execute("PRAGMA user_version").fetchone()==(schema+1,)
            assert db.execute("SELECT invocation FROM rollout_gate").fetchone()==("migrate",)
        subprocess.run([source/"host/ascin-recover",root],check=True,stdout=subprocess.DEVNULL)
        final=finish("migrate")
        assert finish("deliver-migration")["result"]["activation"]=="migrate"
        assert final["result"]["target"]["generation"]==4
        assert final["result"]["migration"]["applied_migrations"]==[f"fixture.v{schema+1}"]
        assert finish("late-check")==late
        assert state("late-remote") == "remote-running"
        cycle(address+peer,secret,repo,receiver_db)
        assert finish("late-remote")["result"] == {"seconds":19}
        with closing(sqlite3.connect(receiver_db)) as db:
            assert db.execute("SELECT seconds,applications FROM setting").fetchone() == (19,1)
        with closing(sqlite3.connect(migrated.as_uri()+"?mode=ro",uri=True)) as db:
            assert db.execute("SELECT count(*) FROM calls WHERE id='late-check'").fetchone()==(1,)
            assert db.execute("SELECT count(*) FROM rollout_gate").fetchone()==(0,)
        submit("after-migration-read","source.read.v1","maintenance",{"path":"README.md"})
        finish("after-migration-read")
        print(f"Passed native rollout, drain timeout, compatible rollback on schema {schema}, "
              f"and schema {schema} to {schema+1} recovery.", flush=True)
    except Exception:
        subprocess.run(["journalctl","--user","-u",unit,"-n","20","--no-pager"],check=False)
        raise
    finally:
        subprocess.run(["systemctl","--user","stop",unit],check=False)
        subprocess.run(["systemctl","--user","disable","--runtime",unit],check=True)
        for ident in ("timeout","switch","rollback","migrate"):
            suffix=hashlib.sha256(f"{root}:{ident}".encode()).hexdigest()[:20]
            subprocess.run(["systemctl","--user","stop",f"ascin-rollout-{suffix}.service"],
                           stderr=subprocess.DEVNULL,check=False)

if __name__ == "__main__":
    scratch = project / ".ascin/scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="native-rollout-", dir=scratch) as work:
        root = Path(work)
        scenario(root / "host", build_fixtures(root))
