"""Test launcher package selection and independent Linux recovery."""
from contextlib import closing
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

from git_pin import PROJECT, HUB, hub
sys.path.insert(0, str(PROJECT / "src"))
sys.path.insert(0, str(PROJECT / "host"))
from host_journal import durable_json
from launcher_bundle import component_source
from host_launcher import Launcher, Systemd, checksum, manifest_checksum
from launcher_bootstrap import Bootstrap
from launcher_bundle import build
from host_takeover import ProcessService


class Interrupted(Exception):
    pass


class InterruptedHost(Launcher):
    def finish(self, record):
        raise Interrupted()


class LocalBootstrap(Bootstrap):
    def trial(self, package, digest, current):
        binary = self.root / "artifacts" / current["artifact_sha256"]
        outcome = subprocess.check_output([sys.executable, "-B", self.root / "bootstrap/launcher_trial.py",
                           self.root, package, digest, binary], timeout=25, text=True)
        return json.loads(outcome)


def check(root, systemd=False, registered=None):
    repo, state = root / "repository", root / "datasets/fixture"
    repo.mkdir()
    with hub(repo,state):
        pass
    with closing(sqlite3.connect(state/"coordination.sqlite")) as db:
        schema,=db.execute("PRAGMA user_version").fetchone()
    for name in ("bootstrap","launcher","launcher-artifacts","artifacts","releases"):
        (root/name).mkdir()
    for name in ("host_journal.py","launcher_bundle.py"):
        shutil.copy2(PROJECT/"src"/name,root/"bootstrap"/name)
    for name in ("launcher_bootstrap.py","launcher_trial.py"):
        shutil.copy2(PROJECT/"host"/name,root/"bootstrap"/name)
    for name in ("host_journal.py","host_launcher.py","rollout_host.py","release_check.py","migration_snapshot.py"):
        shutil.copy2(component_source(PROJECT/"src", name),root/"launcher"/name)
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1",0))
        port=sock.getsockname()[1]
    unit=subprocess.check_output(["systemd-escape","--path","--template=ascin-hub@.service",root],
                                 text=True).strip() if systemd else "ascin-local-trial.service"
    durable_json(root/"host.json",{"host_id":"host","hub_id":"hub","repository":str(repo),"unit":unit,"port":port})
    durable_json(state/"dataset.json",{"hub_id":"hub","dataset_id":"fixture"})
    (root/"service.token").write_text(secrets.token_hex(32))
    artifact=checksum(HUB)
    shutil.copy2(HUB,root/"artifacts"/artifact)
    private=root/"approval.key"
    subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True)
    subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",root/"approval.pub"],check=True)

    def sign(ident,document):
        request, detached=root/(ident+".json"),root/(ident+".sig")
        durable_json(request,document)
        subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",request,"-out",detached],check=True)
        return request,detached

    def release(name,generation,previous=None,required=None):
        manifest={"version":1,"target":"linux-x86_64","schema_version":schema,
                  "previous_release":previous[0] if previous else None,"artifact_sha256":artifact}
        digest=manifest_checksum(manifest)
        record={"release_id":name,"manifest":manifest,"manifest_sha256":digest,
                "validations":[{"state":"succeeded","evidence":{"manifest_sha256":digest,"artifact_sha256":artifact}}],
                "rehearsals":[]}
        if previous:
            record["rehearsals"].append({"state":"succeeded","evidence":{
                "manifest_sha256":digest,"previous_manifest_sha256":previous[1],
                "recovery":{"strategy":"compatible-rollback"},"migration":{"from_schema":schema,"to_schema":schema}}})
        durable_json(root/"releases"/(digest+".json"),record)
        document={"version":1,"action":"activate","transaction_id":name,"host_id":"host","hub_id":"hub",
                  "expected_generation":generation,"release_id":name,"manifest_sha256":digest,
                  "release_evidence_sha256":manifest_checksum(record),"dataset_id":"fixture"}
        if required:
            document["required_launcher_sha256"]=required
        return sign(name,document),(name,digest)

    def bundle(name, change, external=None):
        archive=root/(name+".zip")
        if external is None:
            components=root/name
            shutil.copytree(root/"launcher",components)
            shutil.copy2(PROJECT/"src"/"store.rs",components/"store.rs")
            script=components/"host_launcher.py"
            script.write_text(change(script.read_text()))
            build(components,archive)
        else:
            shutil.copy2(external,archive)
        digest=checksum(archive)
        archive.rename(root/"launcher-artifacts"/digest)
        return digest

    before=bundle("before",lambda text:text+"\n# previous launcher\n")
    after=bundle("after",lambda text:text+"\n# candidate launcher\n",registered)
    bad=bundle("broken",lambda text:text.replace('def serve(self):','def serve(self):\n        raise RuntimeError("broken trial fixture")'))
    interrupted=bundle("interrupt",lambda text:text+"\n# interrupted trial package\n")

    def approval(ident,digest,generation):
        return sign(ident,{"action":"launcher.activate.v1","transaction_id":ident,"launcher_sha256":digest,
                           "expected_generation":generation,"host_id":"host","hub_id":"hub"})

    def command(operation,*args):
        return [sys.executable,"-B",root/"bootstrap/launcher_bootstrap.py",root,operation,*args]

    if systemd:
        unit_file=root/unit
        shutil.copy2(PROJECT/"host/ascin-hub@.service",unit_file)
        subprocess.run(["systemctl","--user","link","--runtime",unit_file],check=True)
        service=Systemd(unit)
        boot=Bootstrap(root)
    else:
        service=ProcessService(root)
        boot=LocalBootstrap(root)

    try:
        first, first_ref=release("initial",0)
        assert Launcher(root,service).submit(*first)["phase"]=="confirmed"
        live=service.pid()
        initial_trial = boot.upgrade(*approval("initial-launcher",before,0))
        assert initial_trial["phase"]=="confirmed", initial_trial
        assert service.pid()==live and boot.selection()["default"]==before
        failed=boot.upgrade(*approval("failed-trial",bad,1))
        assert failed["phase"]=="failed" and boot.selection()["default"]==before
        assert service.pid()==live

        if systemd:
            # Suspend the disposable trial helper so the upgrade command can be killed before confirmation.
            probe=root/"bootstrap/launcher_trial.py"
            original=probe.read_text()
            probe.write_text(original.replace("    os.umask(0o077)", """    import time
    host=Path(sys.argv[1])
    (host/"fixture-trial-started").touch()
    time.sleep(3)
    (host/"fixture-trial-left").touch()
    raise SystemExit(59)
    os.umask(0o077)"""))
            with subprocess.Popen(command("upgrade",*approval("interrupted-trial",interrupted,1)),
                                  stdout=subprocess.DEVNULL) as trial:
                deadline=time.monotonic()+15
                while not (root/"fixture-trial-started").exists() and time.monotonic()<deadline:
                    time.sleep(.05)
                assert (root/"fixture-trial-started").exists()
                trial.send_signal(signal.SIGKILL)
                trial.wait(5)
            assert boot.selection()["trials"]["interrupted-trial"]["phase"]=="testing"
            subprocess.run([PROJECT/"host/ascin-recover",root],stdout=subprocess.DEVNULL,check=True)
            deadline=time.monotonic()+8
            while not (root/"fixture-trial-left").exists() and time.monotonic()<deadline:
                time.sleep(.05)
            assert (root/"fixture-trial-left").exists()
            probe.write_text(original)
        else:
            # Same durable state a killed upgrader leaves. The native run exercises the real signal.
            record=boot.selection()
            record["pending"]="interrupted-trial"
            record["trials"]["interrupted-trial"]={"phase":"testing","previous":before}
            durable_json(root/"launcher-selection.json",record)
            subprocess.run([PROJECT/"host/ascin-recover",root],stdout=subprocess.DEVNULL,check=True)
        assert boot.selection()["trials"]["interrupted-trial"]["phase"]=="failed"
        assert boot.selection()["default"]==before and service.pid()==live

        os.environ["ASCIN_LAUNCHER_DIGEST"]=before
        next_args, next_ref=release("bound-in-flight",1,first_ref,before)
        try:
            InterruptedHost(root,service).submit(*next_args)
        except Interrupted:
            pass
        else:
            raise AssertionError("expected durable prepared transaction")
        assert Launcher(root,service).journal()["transactions"]["bound-in-flight"]["launcher_digest"]==before
        pending=boot.upgrade(*approval("passing-trial",after,1))
        assert pending["phase"]=="waiting" and boot.selection()["default"]==before
        if systemd:
            subprocess.run([PROJECT/"host/ascin-recover",root],stdout=subprocess.DEVNULL,check=True)
        else:
            Launcher(root,service).recover()
        host_record=Launcher(root,service).journal()
        assert host_record["transactions"]["bound-in-flight"]["phase"]=="confirmed"
        assert host_record["transactions"]["bound-in-flight"]["launcher_digest"]==before
        switched=service.pid()

        required, _=release("both-upgrades",2,next_ref,after)
        try:
            Launcher(root,service).submit(*required)
        except ValueError as err:
            assert "required launcher" in str(err)
        else:
            raise AssertionError("hub upgrade ran before its launcher")
        final=boot.resume()
        assert final["generation"]==2 and final["default"]==after and final["previous"]==before
        assert final["trials"]["passing-trial"]["evidence"]["recovered"]
        assert service.pid()==switched
        os.environ["ASCIN_LAUNCHER_DIGEST"]=after
        if systemd:
            rollout=json.loads(subprocess.check_output(command("exec","submit",*required),text=True))
        else:
            rollout=Launcher(root,service).submit(*required)
        assert rollout["phase"]=="confirmed" and rollout["launcher_digest"]==after
        print(json.dumps({"last_confirmed":after,"previous":before,"generation":final["generation"],
                          "failed_trial":failed["phase"],"abandoned_trial":"failed",
                          "takeover_launcher":host_record["transactions"]["bound-in-flight"]["launcher_digest"],
                          "combined_release_launcher":rollout["launcher_digest"],
                          "service_account_trial":final["trials"]["passing-trial"]["evidence"]}),flush=True)
    finally:
        service.stop()
        os.environ.pop("ASCIN_LAUNCHER_DIGEST",None)
        if systemd:
            subprocess.run(["systemctl","--user","disable","--runtime",unit],check=True)


if __name__=="__main__":
    scratch=PROJECT/".ascin/scratch"
    scratch.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="launcher-upgrade-",dir=scratch) as directory:
        artifact=Path(sys.argv[sys.argv.index("--artifact")+1]).resolve() if "--artifact" in sys.argv else None
        check(Path(directory),systemd="--systemd" in sys.argv[2:],registered=artifact)
