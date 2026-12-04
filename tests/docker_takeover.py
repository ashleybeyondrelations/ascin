"""Run a fenced ascin takeover and startup recovery on two disposable Docker hosts."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

if sys.argv[1:2] != ["--inside"]:
    from git_pin import HUB, PROJECT

FIXTURE = Path("/fixture")
PEER = "/receivers/ascin.tool-peer"
SCRIPT = "/fixture/host_test.py"


def run(*args, **kwargs):
    return subprocess.run(args, check=True, timeout=45, **kwargs)


def wait_for(predicate):
    for _ in range(150):
        value = predicate()
        if value:
            return value
        time.sleep(.1)
    raise AssertionError("timed out waiting for Docker test checkpoint")


def inside(action, *args):
    sys.path[:0] = [str(FIXTURE / "bootstrap"), str(FIXTURE / "launcher")]
    from host_launcher import Launcher
    from launcher_bootstrap import Bootstrap
    from receiver import cycle, request
    url = "http://127.0.0.1:8123"
    if action == "initialize":
        with subprocess.Popen([FIXTURE / "ascin", FIXTURE / "repository",
                               FIXTURE / "datasets/current"], stdout=subprocess.PIPE,
                              env=dict(os.environ, ASCIN_TOKEN="fixture-initialization")) as hub:
            try:
                assert hub.stdout.readline().startswith(b"http://127.0.0.1:")
            finally:
                hub.terminate()
                hub.wait(timeout=10)
    elif action == "submit":
        # Reuse the launcher with a process supervisor for a container without systemd.
        class Service:
            process = None

            def start(self):
                self.process = subprocess.Popen([sys.executable, "-B",
                    FIXTURE / "bootstrap/launcher_bootstrap.py", FIXTURE, "exec", "serve"],
                    stdout=subprocess.DEVNULL)

            def stop(self):
                if self.pid():
                    self.process.terminate()
                    self.process.wait(timeout=5)

            def pid(self):
                return self.process.pid if self.process and self.process.poll() is None else 0

        service = Service()
        try:
            Launcher(FIXTURE, service).submit(FIXTURE / (args[0] + ".json"), FIXTURE / (args[0] + ".sig"))
            service.process.wait()
        finally:
            service.stop()
    elif action == "api":
        method, path, *body = args
        token_file = "receiver.token" if path.startswith(PEER) and not path.endswith("credential") else "service.token"
        token = (FIXTURE / token_file).read_text()
        if path.endswith("/credential"):
            from urllib.request import Request, urlopen
            req = Request(url + path, data=body[0].encode(), method=method,
                          headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
            with urlopen(req,timeout=5) as reply:
                assert reply.status == 204
        else:
            print(json.dumps(request(url, token, method, path, json.loads(body[0]) if body else None)))
    elif action == "receiver":
        cycle(url + PEER, (FIXTURE / "receiver.token").read_text(),
              FIXTURE / "repository", FIXTURE / "receiver.sqlite", defer=bool(args))
    elif action == "arm-trial":
        class InterruptedTrial(Bootstrap):
            def trial(self, package, digest, current):
                (FIXTURE / "trial-started").touch()
                time.sleep(300)
                raise AssertionError("container was expected to stop during trial")

        InterruptedTrial(FIXTURE).upgrade(FIXTURE / "trial.json", FIXTURE / "trial.sig")


def exercise(root, image):
    sys.path.insert(0, str(PROJECT / "src"))
    from host_journal import durable_json, read_json
    from host_launcher import checksum, manifest_checksum
    from launcher_bundle import build, extract

    names = ["ascin-test-" + secrets.token_hex(6) + "-" + host for host in ("a","b")]
    for name in ("bootstrap", "launcher", "launcher-artifacts", "releases", "artifacts", "repository",
                 "datasets/current"):
        (root / name).mkdir(parents=True)
    shutil.copy2(HUB, root / "ascin")
    shutil.copy2(__file__, root / "host_test.py")
    shutil.copy2(PROJECT / "examples/receiver.py", root / "receiver.py")
    shutil.copy2(PROJECT / "host/ascin-recover", root)
    for name in ("host_launcher", "host_journal", "migration_snapshot", "release_check", "rollout_host"):
        shutil.copy2(PROJECT / f"src/{name}.py", root / "launcher")
    shutil.copy2(PROJECT / "src/store.rs", root / "launcher/store.rs")
    for path in ("src/host_journal.py", "src/launcher_bundle.py", "host/launcher_bootstrap.py"):
        shutil.copy2(PROJECT / path, root / "bootstrap")
    run("git", "init", "-qb", "main", root / "repository")
    run("git", "-C", root / "repository", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
        "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "initial")
    (root / "host.json").touch()
    for host in ("a", "b"):
        durable_json(root / f"host-{host}.json", {"host_id":host, "hub_id":"ascin-test",
                     "unit":"ascin-fixture.service", "port":8123, "repository":"/fixture/repository"})
    durable_json(root / "datasets/current/dataset.json", {"hub_id":"ascin-test", "dataset_id":"current"})
    for token in ("receiver.token", "service.token"):
        (root / token).write_text(secrets.token_hex(32))
    private = root / "approval.key"
    run("openssl", "genpkey", "-algorithm", "ED25519", "-out", private)
    run("openssl", "pkey", "-in", private, "-pubout", "-out", root / "approval.pub")

    def sign(ident, document):
        path = root / (ident + ".json")
        durable_json(path, document)
        run("openssl", "pkeyutl", "-sign", "-rawin", "-inkey", private, "-in", path, "-out",
            root / (ident + ".sig"))

    def docker_exec(node, action, *args):
        return ("docker", "exec", names[node], "python3", "-B", SCRIPT, "--inside", action, *args)

    def api(node, method, path, body=None):
        args = [] if body is None else [json.dumps(body)]
        output = subprocess.check_output(docker_exec(node, "api", method, path, *args), timeout=5)
        return json.loads(output)

    def serving(node):
        # Docker exec and the HTTP client both have bounded waits.
        result = subprocess.run(docker_exec(node,"api","GET","/tools"),
                                capture_output=True, timeout=8)
        return result.returncode == 0

    def outcome():
        with closing(sqlite3.connect(root / "receiver.sqlite")) as db:
            assert db.execute("SELECT seconds,applications FROM setting").fetchone() == (17,1)
            attempt, result, acknowledged = db.execute(
                "SELECT attempt,outcome,acknowledged FROM deliveries WHERE id='sampling-change'").fetchone()
            return {"attempt":attempt,"outcome":json.loads(result)}, acknowledged

    created = []
    children = []
    try:
        for node,host in enumerate(("a","b")):
            run("docker","run","-d","--name",names[node],"--network","none","--cap-drop","ALL",
                "--security-opt","no-new-privileges","--user",f"{os.getuid()}:{os.getgid()}",
                "--mount",f"type=bind,source={root},target=/fixture",
                "--mount",f"type=bind,source={root / ('host-'+host+'.json')},target=/fixture/host.json,readonly",
                "--entrypoint","/bin/sh",image,"-ec",
                'if test -f "/fixture/start-$(hostname)"; then '
                '/fixture/ascin-recover /fixture >/dev/null; '
                'exec python3 -B /fixture/bootstrap/launcher_bootstrap.py /fixture exec serve; fi; '
                'exec sleep infinity',stdout=subprocess.DEVNULL)
            created.append(names[node])
        run(*docker_exec(0,"initialize"))
        with closing(sqlite3.connect(root / "datasets/current/coordination.sqlite")) as db:
            schema, = db.execute("PRAGMA user_version").fetchone()
        artifact = checksum(root / "ascin")
        os.link(root / "ascin", root / "artifacts" / artifact)
        manifest = {"version":1, "target":"linux-x86_64", "schema_version":schema,
                    "artifact_sha256":artifact, "previous_release":None}
        digest = manifest_checksum(manifest)
        evidence = {"release_id":"test-release","manifest_sha256":digest,"manifest":manifest,
                    "rehearsals":[],"validations":[{"state":"succeeded",
                    "evidence":{"manifest_sha256":digest,"artifact_sha256":artifact}}]}
        durable_json(root / "releases" / (digest + ".json"), evidence)

        def approval(ident, host, generation, action, **extra):
            sign(ident, {"version":1,"transaction_id":ident,"action":action,"host_id":host,
                 "hub_id":"ascin-test","expected_generation":generation,"release_id":"test-release",
                 "manifest_sha256":digest,"release_evidence_sha256":manifest_checksum(evidence),
                 "dataset_id":"current",**extra})

        approval("initial","a",0,"activate")
        children.append(subprocess.Popen(docker_exec(0,"submit","initial")))
        wait_for(lambda: serving(0))
        receiver_digest = hashlib.sha256((root / "receiver.token").read_bytes()).hexdigest()
        # Enrollment is a 204 response handled separately below.
        run(*docker_exec(0,"api","PUT",PEER+"/credential",json.dumps({"token_sha256":receiver_digest})))
        api(0,"PUT","/jobs/receiver",{"receiver":"ascin.tool-peer","job_type":"ascin.receiver.v1"})
        path = "/invocations/sampling-change"
        command = {"job":"receiver","tool":"receiver.interval.v1","input":{"seconds":17}}
        assert api(0,"PUT",path,command)["state"] == "remote-queued"
        run(*docker_exec(0,"receiver","disconnect"))
        assert outcome()[1] == 0 and api(0,"GET",path)["state"] == "remote-running"
        approval("no-fence","b",1,"takeover")
        rejected = subprocess.run(docker_exec(1,"submit","no-fence"),capture_output=True,timeout=10)
        assert rejected.returncode and b"requires signed evidence" in rejected.stderr, rejected.stderr
        run("docker","kill",names[0],stdout=subprocess.DEVNULL)
        assert subprocess.check_output(["docker","inspect","-f","{{.State.Running}}",names[0]],text=True).strip()=="false"
        approval("replace","b",1,"takeover",fenced_host="a",fence_evidence="Docker container stopped: "+names[0])
        children.append(subprocess.Popen(docker_exec(1,"submit","replace")))
        wait_for(lambda: serving(1))
        wait_for(lambda: read_json(root / "journal.json")["transactions"]["replace"]["phase"] == "confirmed")
        selected = read_json(root / "journal.json")["selected"]
        assert (selected["host_id"],selected["generation"],selected["dataset_id"]) == ("b",2,"current")
        assert api(1,"GET",path)["state"] == "remote-running"

        delivery, _ = outcome()
        report = PEER + "/outcomes/sampling-change"
        # Simulate a successful server commit with its reply lost. Leave the local outbox unacknowledged.
        assert api(1,"PUT",report,delivery)["state"] == "succeeded"
        assert outcome()[1] == 0
        run(*docker_exec(1,"receiver"))
        receipt = api(1,"GET",path)
        assert receipt["result"] == {"seconds":17} and outcome()[1] == 1
        assert api(1,"PUT",path,command) == receipt

        def package():
            archive = root / "bundle.zip"
            build(root / "launcher", archive)
            name = checksum(archive)
            archive.rename(root / "launcher-artifacts" / name)
            return name

        confirmed = package()
        installed = root / "launchers" / confirmed
        installed.mkdir(parents=True)
        extract(root / "launcher-artifacts" / confirmed, confirmed, installed)
        durable_json(root / "launcher-selection.json", {"version":1,"generation":1,"default":confirmed,
                     "previous":None,"pending":None,"trials":{}})
        with (root / "launcher/host_launcher.py").open("a") as stream:
            stream.write("\n# New package under test.\n")
        candidate = package()
        sign("trial", {"action":"launcher.activate.v1","transaction_id":"trial","launcher_sha256":candidate,
                       "expected_generation":1,"host_id":"b","hub_id":"ascin-test"})
        children.append(subprocess.Popen(docker_exec(1,"arm-trial")))
        wait_for(lambda: (root / "trial-started").exists())
        hostname = subprocess.check_output(["docker","exec",names[1],"hostname"],text=True).strip()
        (root / ("start-" + hostname)).touch()
        run("docker","kill",names[1],stdout=subprocess.DEVNULL)
        run("docker","start",names[1],stdout=subprocess.DEVNULL)
        wait_for(lambda: serving(1))
        state = read_json(root / "launcher-selection.json")
        assert state["trials"]["trial"]["phase"] == "failed"
        assert state["pending"] is None and state["default"] == confirmed and state["generation"] == 1
        assert api(1,"GET",path) == receipt and outcome()[1] == 1
        with closing(sqlite3.connect(root / "datasets/current/coordination.sqlite")) as db:
            assert db.execute("SELECT count(*) FROM receiver_attempts WHERE invocation='sampling-change'").fetchone() == (1,)
        print("Passed Docker fencing, takeover, one receiver effect and receipt, and launcher restart recovery.")
    finally:
        for name in reversed(created):
            subprocess.run(["docker","rm","-f",name],timeout=15,stdout=subprocess.DEVNULL,check=False)
        for process in children:
            process.wait(timeout=10)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--inside"]:
        inside(*sys.argv[2:])
    else:
        scratch = PROJECT / ".ascin/scratch"
        scratch.mkdir(parents=True,exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="docker-acceptance-",dir=scratch) as work:
            exercise(Path(work),sys.argv[2])
