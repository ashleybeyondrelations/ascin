"""Run the candidate against a disposable coordinator under the service account."""
from contextlib import closing
from pathlib import Path
import json
import os
import secrets
import selectors
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile

from host_journal import durable_json
from launcher_bundle import installed, require


class Interrupted(Exception):
    pass


class TrialService:
    def __init__(self, package, root):
        self.command = [sys.executable, "-B", package / "host_launcher.py", root, "serve"]
        self.process = None
        self.interrupt = False

    def pid(self):
        return self.process.pid if self.process and self.process.poll() is None else 0

    def start(self):
        if not self.pid():
            self.process = subprocess.Popen(self.command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)

    def stop(self):
        if self.pid():
            self.process.terminate()
            self.process.wait(5)
        if self.interrupt:
            self.interrupt = False
            raise Interrupted()


def initialize(binary, repository, state):
    with subprocess.Popen([binary,repository,state],stdout=subprocess.PIPE,
                          env=dict(os.environ,ASCIN_TOKEN=secrets.token_hex(32),ASCIN_PORT="0")) as proc:
        try:
            with selectors.DefaultSelector() as ready:
                ready.register(proc.stdout,selectors.EVENT_READ)
                require(ready.select(5) and proc.stdout.readline(512).startswith(b"http://127.0.0.1:"),
                        "disposable hub did not start")
        finally:
            proc.terminate()
            proc.wait(5)


def trial(host, package, digest, binary):
    installed(package,digest)
    # This independent entry point loads the candidate only after checking its package.
    sys.path.insert(0,str(package))
    from host_launcher import Launcher, checksum, manifest_checksum

    with tempfile.TemporaryDirectory(prefix="launcher-trial-",dir=host) as work:
        root=Path(work)
        repo,state=root/"repository",root/"datasets/fixture"
        repo.mkdir()
        state.mkdir(parents=True)
        initialize(binary,repo,state)
        with closing(sqlite3.connect(state/"coordination.sqlite")) as db:
            schema,=db.execute("PRAGMA user_version").fetchone()
        (root/"artifacts").mkdir()
        sha=checksum(binary)
        shutil.copy2(binary,root/"artifacts"/sha)
        (root/"releases").mkdir()
        durable_json(state/"dataset.json",{"hub_id":"trial-hub","dataset_id":"fixture"})
        durable_json(root/"launcher-selection.json",{"default":digest})
        with closing(socket.socket()) as sock:
            sock.bind(("127.0.0.1",0))
            port=sock.getsockname()[1]
        durable_json(root/"host.json",{"host_id":"trial-host","hub_id":"trial-hub","repository":str(repo),
                                      "port":port,"unit":"ascin-trial.service"})
        (root/"service.token").write_text(secrets.token_hex(32))
        private=root/"trial-key"
        subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True,timeout=4)
        subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",root/"approval.pub"],check=True,timeout=4)

        def approve(name,generation,previous=None):
            manifest={"version":1,"target":"linux-x86_64","schema_version":schema,
                      "previous_release":"trial-one" if previous else None,"artifact_sha256":sha}
            checksum=manifest_checksum(manifest)
            export={"release_id":name,"manifest":manifest,"manifest_sha256":checksum,
                    "validations":[{"state":"succeeded","evidence":{"manifest_sha256":checksum,"artifact_sha256":sha}}],
                    "rehearsals":[]}
            if previous:
                export["rehearsals"].append({"state":"succeeded","evidence":{
                    "manifest_sha256":checksum,"previous_manifest_sha256":previous,
                    "recovery":{"strategy":"compatible-rollback"},
                    "migration":{"from_schema":schema,"to_schema":schema}}})
            durable_json(root/"releases"/(checksum+".json"),export)
            request,signature=root/(name+".request"),root/(name+".sig")
            durable_json(request,{"version":1,"action":"activate","transaction_id":name,"host_id":"trial-host",
                "hub_id":"trial-hub","expected_generation":generation,"release_id":name,
                "manifest_sha256":checksum,"release_evidence_sha256":manifest_checksum(export),
                "dataset_id":"fixture","required_launcher_sha256":digest})
            subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",request,"-out",signature],
                           check=True,timeout=4)
            return request,signature,checksum

        os.environ["ASCIN_LAUNCHER_DIGEST"]=digest
        service=TrialService(package,root)
        launcher=Launcher(root,service)
        try:
            request,signature,first=approve("trial-one",0)
            initial=launcher.submit(request,signature)
            require(initial["phase"]=="confirmed" and initial["observed_pid"]==service.pid(),
                    "candidate failed to acknowledge initial service")
            request,signature,_=approve("trial-two",1,first)
            service.interrupt=True
            try:
                launcher.submit(request,signature)
                raise RuntimeError("candidate did not exercise interruption")
            except Interrupted:
                pass
            require(service.pid()==0 and launcher.journal()["selected"]["generation"]==1,
                    "candidate did not stop before the commit")
            recovered=Launcher(root,service).recover()
            receipt=recovered["transactions"]["trial-two"]
            require(recovered["pending"] is None and receipt["phase"]=="confirmed"
                    and receipt["launcher_digest"]==digest and receipt["observed_pid"]==service.pid(),
                    "candidate did not recover its pinned transaction")
            return {"launcher_sha256":digest,"uid":os.geteuid(),"recovered":True,
                    "generation":receipt["target"]["generation"],"schema_version":schema}
        finally:
            service.stop()


if __name__=="__main__":
    os.umask(0o077)
    print(json.dumps(trial(Path(sys.argv[1]),Path(sys.argv[2]),sys.argv[3],Path(sys.argv[4]))))
