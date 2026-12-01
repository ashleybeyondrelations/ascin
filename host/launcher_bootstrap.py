"""Select and trial Linux launcher packages independently of coordination."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time
from zipfile import BadZipFile

from host_journal import durable_json, maintenance_lock, read_json
from launcher_bundle import extract, installed, require, sha


class Bootstrap:
    def __init__(self, root):
        self.root = root.resolve(strict=True)
        self.path = self.root / "launcher-selection.json"
        self.journal = self.root / "journal.json"

    def selection(self):
        if not self.path.exists():
            return {"version":1, "default":None, "generation":0, "pending":None, "trials":{}}
        selection = read_json(self.path)
        require(selection["version"] == 1, "unsupported launcher selection record")
        return selection

    def host_transaction(self):
        if self.journal.exists():
            journal = read_json(self.journal)
            if journal["pending"] is not None:
                return journal["transactions"][journal["pending"]]
        return None

    def package(self, digest):
        require(isinstance(digest,str) and re.fullmatch(r"[0-9a-f]{64}",digest), "invalid launcher digest")
        package = self.root / "launchers" / digest
        return package, installed(package,digest)

    def stage(self, digest):
        directory = self.root / "launchers"
        directory.mkdir(exist_ok=True)
        package = directory / digest
        if not package.exists():
            with tempfile.TemporaryDirectory(prefix=".launcher-", dir=directory) as work:
                staging = Path(work) / "package"
                staging.mkdir()
                extract(self.root / "launcher-artifacts" / digest, digest, staging)
                sync_directory(staging)
                staging.rename(package)
                sync_directory(directory)
                sync_directory(self.root)
        return self.package(digest)

    def approved(self, request, signature):
        data, signed = request.read_bytes(), signature.read_bytes()
        require(len(data)<=8192 and len(signed)==64, "invalid launcher approval envelope")
        key = self.root / "approval.pub"
        with tempfile.TemporaryDirectory(prefix="launcher-approval-",dir=self.root) as work:
            body, sig, public = [Path(work)/name for name in ("body","sig","pub")]
            body.write_bytes(data)
            sig.write_bytes(signed)
            authority = key.read_bytes()
            public.write_bytes(authority)
            checked = subprocess.run(["openssl","pkeyutl","-verify","-pubin","-inkey",public,
                                      "-rawin","-in",body,"-sigfile",sig],capture_output=True,timeout=5)
        require(checked.returncode==0, "launcher approval signature is invalid")
        approval=json.loads(data)
        config=read_json(self.root/"host.json")
        require(isinstance(approval,dict) and set(approval)==
                {"action","transaction_id","launcher_sha256","expected_generation","host_id","hub_id"},
                "invalid launcher approval fields")
        require(approval["action"]=="launcher.activate.v1"
                and approval["host_id"]==config["host_id"] and approval["hub_id"]==config["hub_id"],
                "approval is for a different launcher operation, host or hub")
        require(type(approval["expected_generation"]) is int and approval["expected_generation"]>=0,
                "invalid launcher generation")
        require(isinstance(approval["transaction_id"],str) and re.fullmatch(r"[A-Za-z0-9-]{1,64}",approval["transaction_id"])
                and isinstance(approval["launcher_sha256"],str) and re.fullmatch(r"[0-9a-f]{64}",approval["launcher_sha256"]),
                "invalid launcher transaction ID or digest")
        return approval,sha(data),sha(authority)

    def fail_abandoned(self, selection):
        ident=selection["pending"]
        if ident and selection["trials"][ident]["phase"]=="testing":
            trial=selection["trials"][ident]
            trial.update(phase="failed",detail="launcher trial interrupted before confirmation")
            selection["pending"]=None
            durable_json(self.path,selection)

    def upgrade(self,request,signature):
        approval,fingerprint,signer=self.approved(request,signature)
        ident=approval["transaction_id"]
        with maintenance_lock(self.root / "maintenance.lock"):
            selection=self.selection()
            self.fail_abandoned(selection)
            trial=selection["trials"].get(ident)
            if trial is None:
                require(selection["pending"] is None,"another launcher upgrade is pending")
                require(approval["expected_generation"]==selection["generation"],"stale launcher generation")
                self.stage(approval["launcher_sha256"])
                trial={"phase":"waiting","approval":approval,"approval_sha256":fingerprint,
                       "signer_sha256":signer,"previous":selection["default"]}
                selection["pending"]=ident
                selection["trials"][ident]=trial
                durable_json(self.path,selection)
            else:
                require(trial["approval_sha256"]==fingerprint,"launcher transaction ID already used")
            if selection["pending"]==ident:
                self.advance(selection)
            return trial

    def resume(self):
        with maintenance_lock(self.root / "maintenance.lock"):
            selection=self.selection()
            self.fail_abandoned(selection)
            if selection["pending"]:
                self.advance(selection)
            return selection

    def recover(self):
        with maintenance_lock(self.root / "maintenance.lock"):
            self.fail_abandoned(self.selection())
        self.execute("recover", [])

    def advance(self,selection):
        if self.host_transaction() is not None:
            return
        trial=selection["trials"][selection["pending"]]
        approval=trial["approval"]
        trial["phase"]="testing"
        durable_json(self.path,selection)
        try:
            package,manifest=self.package(approval["launcher_sha256"])
            current=read_json(self.journal)["selected"]
            require(current and current["schema_version"] in manifest["coordinator_schemas"],
                    "candidate launcher cannot serve the selected coordinator schema")
            trial["evidence"]=self.trial(package,approval["launcher_sha256"],current)
            trial["phase"]="confirmed"
            selection["previous"]=selection["default"]
            selection["default"]=approval["launcher_sha256"]
            selection["generation"]+=1
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyError, BadZipFile) as error:
            trial.update(phase="failed",detail=str(error)[-1000:])
        selection["pending"]=None
        durable_json(self.path,selection)

    def trial(self,package,digest,current):
        trial_script = self.root / "bootstrap" / "launcher_trial.py"
        binary = self.root / "artifacts" / current["artifact_sha256"]
        with binary.open("rb") as stream:
            require(hashlib.file_digest(stream,"sha256").hexdigest()==current["artifact_sha256"],
                    "serving executable differs from trial input")
        unit = "ascin-launcher-trial-" + secrets.token_hex(12) + ".service"
        start = time.monotonic()
        test = subprocess.run(["systemd-run","--user","--collect","--quiet","--pipe","--wait",
            f"--unit={unit}","--property=RuntimeMaxSec=30s","--property=KillMode=control-group",
            "/usr/bin/python3","-B",trial_script,self.root,package,digest,binary],
            capture_output=True,text=True,timeout=38)
        require(test.returncode==0, test.stderr.strip() or "launcher trial failed")
        evidence=json.loads(test.stdout)
        require(evidence["launcher_sha256"]==digest and evidence["uid"]==os.geteuid()
                and evidence["recovered"] and evidence["generation"]==2, "launcher trial returned unexpected evidence")
        evidence["duration_ms"]=int((time.monotonic()-start)*1000)
        return evidence

    def execute(self,verb,args):
        transaction=self.host_transaction()
        digest=(transaction.get("launcher_digest") if transaction is not None else self.selection()["default"])
        package=self.root / "launcher" if digest is None else self.package(digest)[0]
        env=dict(os.environ)
        env.pop("ASCIN_LAUNCHER_DIGEST",None)
        if digest is not None:
            env["ASCIN_LAUNCHER_DIGEST"]=digest
        if verb=="rollout":
            module=package/"rollout_host.py"
        elif verb=="recover" and (package/"rollout_host.py").is_file():
            module=package/"rollout_host.py"
            args=["drive",*args]
        else:
            module=package/"host_launcher.py"
            args=[verb,*args]
        os.execve("/usr/bin/python3", ["/usr/bin/python3","-B",module,self.root,*args],env)


def sync_directory(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root",type=Path)
    verbs=cli.add_subparsers(dest="operation",required=True)
    for cmd in ("status","resume","recover"):
        verbs.add_parser(cmd)
    upgrade=verbs.add_parser("upgrade")
    upgrade.add_argument("request",type=Path)
    upgrade.add_argument("signature",type=Path)
    execute=verbs.add_parser("exec")
    execute.add_argument("verb",choices=("serve","submit","status","rollout"))
    execute.add_argument("args",nargs=argparse.REMAINDER)
    args=cli.parse_args()
    os.umask(0o077)
    boot=Bootstrap(args.root)
    if args.operation=="exec":
        boot.execute(args.verb,args.args)
    elif args.operation=="recover":
        boot.recover()
    elif args.operation=="upgrade":
        print(json.dumps(boot.upgrade(args.request,args.signature),indent=2))
    else:
        record=boot.resume() if args.operation=="resume" else boot.selection()
        print(json.dumps(record,indent=2))


if __name__=="__main__":
    try:
        main()
    except (OSError,KeyError,ValueError,RuntimeError,BadZipFile,subprocess.SubprocessError) as error:
        print(f"ascin launcher: {error}",file=sys.stderr)
        sys.exit(1)
