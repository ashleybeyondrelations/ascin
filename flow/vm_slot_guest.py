"""Invoke the installed receiver's target-side operations inside one isolated VM."""
import hashlib
import hmac
import json
import os
from pathlib import Path
import subprocess
import shutil
import sys
from urllib.error import HTTPError

from ascin_flow import Client
from fresh_disposable import Pool
from runtime_install import atomic_record, read
from slot_runtime import SlotRuntime


def container_service(host, component):
    from container_service import ContainerService

    if component == "core":
        command = [sys.executable, "-B", host/"bootstrap/launcher_bootstrap.py", host, "exec", "serve"]
    else:
        root = host/"flow/runtime"
        command = [sys.executable, "-IB", root/"launch.py", "serve-disposable", root]
    return ContainerService(host/"service-state"/component, "ascin-"+component+".service", command)


def container_activate(host, request, signature):
    # Resolve the exact same authenticated launcher package as the normal bootstrap.
    sys.path.insert(0, str(host/"bootstrap"))
    from launcher_bootstrap import Bootstrap
    boot = Bootstrap(host)
    transaction = boot.host_transaction()
    digest = transaction.get("launcher_digest") if transaction else boot.selection()["default"]
    package, _ = boot.package(digest)
    os.environ["ASCIN_LAUNCHER_DIGEST"] = digest
    sys.path.insert(0, str(package))
    from host_launcher import Launcher
    Launcher(host, container_service(host, "core")).submit(request, signature)


def dispatch(host, operation, args):
    base=host.parent
    container = os.environ.get("ASCIN_DISPOSABLE_RUNTIME") == "container"
    config=read(host/"host.json")
    api=Client("http://127.0.0.1:"+str(config["port"]),(host/"service.token").read_text().strip())
    if operation == "initialize":
        revision,schema=args
        copy=base/"repository"
        repo=Path(config["repository"])
        if copy.is_dir():
            # The repository directory is case-owned, its ancestors are owned
            # by root. Copy into it so interrupted staging can be replayed.
            shutil.copytree(copy,repo,dirs_exist_ok=True)
            shutil.rmtree(copy)
        if subprocess.check_output(["git","-C",repo,"rev-parse","HEAD"],text=True).strip()!=revision["commit"]:
            raise ValueError("disposable guest repository differs from the reviewed commit")
        with (host/"artifacts"/revision["artifact"]).open("rb") as f:
            if hashlib.file_digest(f,"sha256").hexdigest()!=revision["artifact"]:
                raise ValueError("guest executable digest mismatch")
        pin="refs/ascin/pins/"+revision["commit"]
        retained=subprocess.run(["git","-C",repo,"rev-parse","--verify",pin+"^{commit}"],
                                text=True,capture_output=True)
        if retained.returncode or retained.stdout.strip()!=revision["commit"]:
            raise ValueError("guest repository lacks the reviewed serving pin "+pin)
        marker=base/"prepared.json"
        if marker.exists():
            prepared=read(marker)
            if prepared["revision"] != revision or prepared["schema"] != schema:
                raise ValueError("guest already bound to another release")
            return prepared["database_sha256"]
        config.update(unit=subprocess.check_output(
            ["systemd-escape","--path","--template=ascin-hub@.service",host],text=True).strip())
        atomic_record(host/"host.json",config)
        for folder in ("approvals","datasets"):
            (host/folder).mkdir(mode=0o700,exist_ok=True)
        if not container:
            units=Path.home()/".config/systemd/user"
            units.mkdir(parents=True,exist_ok=True)
            # Unit contents are supplied with the controller, outside the candidate source tree.
            (units/"ascin-hub@.service").write_text("[Unit]\nDescription=Ascin disposable (%f)\n[Service]\n"
                'Type=exec\nExecStart=/usr/bin/python3 -B "%f/bootstrap/launcher_bootstrap.py" "%f" exec serve\n'
                "KillMode=control-group\nTimeoutStartSec=15s\nTimeoutStopSec=15s\nUMask=0077\n")
            subprocess.run(["systemctl","--user","daemon-reload"],check=True)
        checksum=Pool.initialize_dataset(host,repo,revision["artifact"],schema,in_container=container)
        atomic_record(marker,{"revision":revision,"schema":schema,"database_sha256":checksum})
        return checksum
    if operation == "activate":
        from native_receiver import NativeTargets
        req=base/"request.json"
        signed=read(req)
        if not NativeTargets.confirmed_activation(host,req,signed):
            if container:
                container_activate(host, req, base/"request.sig")
            else:
                subprocess.run([sys.executable,"-B",host/"bootstrap/launcher_bootstrap.py",host,"exec",
                                "submit",req,base/"request.sig"],stdout=subprocess.DEVNULL,check=True,timeout=90)
        return None
    if operation == "snapshot":
        from native_receiver import NativeTargets
        return NativeTargets.local_snapshot(host,*args)
    if operation == "inspect":
        from native_receiver import NativeTargets
        _,state=NativeTargets(None,{},None).inspect(host,args[0])
        return state
    if operation in ("fixture_api","enroll_managed_fixture"):
        key=hmac.digest(api.token.encode(),b"ascin.managed-hints-fixture.v1","sha256").hex()
        if operation == "enroll_managed_fixture":
            return api.call("PUT","/participants/managed-hints-fixture",{
                "role":"managed-hints-fixture.v1","receiver":"ascin.coordination",
                "token_sha256":hashlib.sha256(key.encode()).hexdigest()})
        api=Client(api.url,key)
    if operation in ("api","fixture_api"):
        try:
            return [200,api.call(*args)]
        except HTTPError as error:
            return [error.code,error.read(512).decode(errors="replace")]
    if operation == "reconcile":
        from native_receiver import NativeTargets
        NativeTargets.confirm_failed_target_reconciled(host,args[0])
        return True
    if operation == "registry":
        from utility_enrollment import prepare_registry
        return prepare_registry(host,api,*args)
    if operation == "stage":
        return SlotRuntime(host,host.name).stage(Path(config["repository"]),args[0])
    if operation in ("install","observe"):
        service = container_service(host, "flow") if container else None
        runtime=SlotRuntime(host,api.call("GET","/hub")["hub"],service)
        return getattr(runtime,operation)(*args)
    raise ValueError("unknown disposable VM operation")


if __name__=="__main__":
    try:
        print(json.dumps(dispatch(Path(sys.argv[1]),sys.argv[2],json.load(sys.stdin))))
    except subprocess.CalledProcessError as error:
        detail=error.stderr or "command exited with status "+str(error.returncode)
        if isinstance(detail,bytes):
            detail=detail.decode(errors="replace")
        raise SystemExit(detail.strip()[-1000:])
