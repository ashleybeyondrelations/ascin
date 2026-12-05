"""Invoke the installed receiver's target-side operations inside one isolated VM."""
import hashlib
import fcntl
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
from runtime_install import atomic_record, digest, encode, read
from slot_runtime import SlotRuntime
import originating_thread as thread
from vm_slot import SCRIPTED_WORKER_FILES


def scripted_environment(host):
    worker = host/"scripted-worker"
    if not worker.is_dir():
        return {}
    return {"ASCIN_CODEX_BIN":str(worker/"flow_provider.py"),"ASCIN_CODEX_HEADLESS_WORKERS":"1",
            "ASCIN_TEST_LEASED_CASE":str(worker)}


def container_service(host, component):
    from container_service import ContainerService

    if component == "core":
        command = [sys.executable, "-B", host/"bootstrap/launcher_bootstrap.py", host, "exec", "serve"]
        if scripted := scripted_environment(host):
            command = ["/usr/bin/env", *(name+"="+value for name,value in scripted.items()), *command]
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


def enable_diagnostic(host, api, name, restart):
    """Enable one reviewed switch only in an isolated guest's private settings."""
    if name not in ("shared_test_tool_opportunities", "mediator_decision_logging"):
        raise ValueError("unknown guest diagnostic switch")
    path = host/"runtime-settings.json"
    if host.resolve(strict=True) != host or path.is_symlink():
        raise ValueError("guest settings require private real paths")
    # Every target has a private filesystem destroyed by normal slot reset.
    # Keep exact initial values for audit without introducing a production write.
    from native_batch import write_once
    active = api.call("GET", "/runtime-settings")["settings"]
    before = host/"diagnostic-settings-before.json"
    if before.is_symlink():
        raise ValueError("guest diagnostic history must be private")
    if not before.exists():
        write_once(before, {"settings_file_existed":path.exists(),
                            "settings":read(path) if path.exists() else active})
    if path.exists():
        settings = read(path)
    else:
        settings = api.call("GET", "/runtime-settings")["settings"]
    if not isinstance(settings, dict):
        raise ValueError("guest runtime settings are invalid")
    if settings.get(name) is not True or active.get(name) is not True:
        atomic_record(path, {**settings, name:True}, private=True)
        restart()
    # Retryable even if the service is still starting after a settled restart.
    if api.call("GET", "/runtime-settings")["settings"].get(name) is not True:
        raise ValueError("guest diagnostic switch was not loaded")
    return {"name":name, "enabled":True, "scope":"disposable-guest"}


def dispatch(host, operation, args):
    base=host.parent
    container = os.environ.get("ASCIN_DISPOSABLE_RUNTIME") == "container"
    config=read(host/"host.json")
    api=Client("http://127.0.0.1:"+str(config["port"]),(host/"service.token").read_text().strip())
    if operation == "initialize":
        revision,schema=args
        scripted = scripted_environment(host)
        if scripted:
            worker = host/"scripted-worker"
            fingerprint = digest(encode({name:digest((worker/name).read_bytes()) for name in SCRIPTED_WORKER_FILES}))
            if fingerprint != revision.get("scripted_worker"):
                raise ValueError("scripted worker bytes differ from the protected rehearsal")
            (worker/"flow_provider.py").chmod(0o500)
        elif "scripted_worker" in revision:
            raise ValueError("the guest lost its scripted rehearsal worker")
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
                "KillMode=control-group\nTimeoutStartSec=15s\nTimeoutStopSec=15s\nUMask=0077\n"
                + "".join("Environment="+json.dumps(name+"="+value)+"\n" for name,value in scripted.items()))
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
    if operation == "batch-selection":
        from native_batch import installed_selection
        from native_receiver import NativeTargets
        activation, = args
        _, selection = installed_selection(NativeTargets(None,{},None),host,activation)
        return {**selection,"target_hub":api.call("GET","/hub")["hub"]}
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
    if operation == "batch-stage":
        from native_batch import write_once
        commit, callback = args
        write_once(host/"batch-callback.json",{"callback":callback})
        return SlotRuntime(host,host.name).stage(Path(config["repository"]),commit)
    if operation == "batch-tool-step":
        from disposable_tools import Broker, declarations
        from acceptance_program import FixtureBroker, RetryableRead, UncertainWrite
        from native_batch import write_once
        binding, requirements, ident, request = args
        if (binding["hub"] != api.call("GET", "/hub")["hub"]
                or binding["target"]["fresh_target"] != host.name):
            raise ValueError("registered test tool has a different disposable binding")
        logs = {
            **({"shared-test-tool-opportunities":(Path(config["repository"]), ".ascin/logs/shared-test-tool-opportunities.jsonl")} if "repository" in config else {}),
            "mediator-decisions":(host,"logs/mediator-decisions.jsonl"),
        }
        roots = {"launcher":host}
        if "repository" in config:
            roots["project"] = Path(config["repository"])/".ascin"
        for declaration in declarations(requirements):
            if declaration["operation"] == "log" and "root" in declaration:
                logs[(declaration["root"],declaration["name"])] = (
                    roots[declaration["root"]], "logs/"+declaration["name"]+".jsonl")
        def restart(operation_id):
            service = container_service(host,"flow") if container else None
            unit = None if container else SlotRuntime(host,host.name).service.unit
            restarter = FixtureBroker(api,{"restart":True},binding,host,write_once,
                                      restart_unit=unit,restart_service=service)
            return restarter.restart(operation_id)
        def diagnostics(name):
            from runtime_install import Service
            service = container_service(host,"core") if container else Service(config["unit"])
            lock_fd = os.open(host/"diagnostic-settings.lock", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            with os.fdopen(lock_fd, "a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                return enable_diagnostic(host, api, name, service.restart)
        try:
            return {"result":Broker(api,host,binding,requirements,restart,diagnostics=diagnostics,logs=logs).execute(ident,request)}
        except RetryableRead as error:
            return {"retry_read":str(error)}
        except UncertainWrite as error:
            return {"uncertain_write":str(error)}
        except TimeoutError as error:
            return {"pending":str(error)}
    if operation in ("batch-program-ready","batch-program-step"):
        from acceptance_program import FixtureBroker, RetryableRead, UncertainWrite, check_fixture_readiness
        from native_batch import write_once
        from native_receiver import identifier
        binding, requirements, approved_routes, *step = args
        if binding["hub"] != api.call("GET","/hub")["hub"] or binding["target"]["fresh_target"] != host.name:
            raise ValueError("batch program has a different guest binding")
        root = host/"flow"/thread.DISPOSABLE_SETUP
        program_policy = root/"programs.json"
        policy = read(program_policy) if program_policy.is_file() else {"hub":host.name, "identities":{}}
        for identity, routes in approved_routes.items():
            enrolled = policy["identities"].get(identity)
            if not enrolled or not all(route in enrolled["routes"] for route in routes):
                raise ValueError("a reviewed request route is unavailable inside the batch guest")
        policy["identities"] = {identity:{**policy["identities"][identity],"routes":routes}
                                for identity,routes in approved_routes.items()}
        if operation == "batch-program-ready":
            check_fixture_readiness(policy,requirements)
            return True
        directory, ident, request = step
        ledger = host/"batch-programs"/identifier(directory)
        restart = request["operation"] == "restart"
        restart_unit = SlotRuntime(host,host.name).service.unit if restart and not container else None
        service = container_service(host,"flow") if restart and container else None
        broker = FixtureBroker(api,policy,binding,ledger,write_once,
                               restart_unit=restart_unit,restart_service=service,requirements=requirements)
        try:
            return {"result":broker.execute(identifier(ident),request)}
        except RetryableRead as error:
            return {"retry_read":str(error)}
        except UncertainWrite as error:
            return {"uncertain_write":str(error)}
        except TimeoutError as error:
            return {"pending":str(error)}
    if operation == "batch-runtime-proof":
        from runtime_probe import probe
        binding, = args
        policy = read(host/"flow"/thread.DISPOSABLE_SETUP/"verification.json")
        actor = Client(api.url,Path(policy["credential_file"]).read_text().strip())
        try:
            return {"result":probe(actor,policy,binding)}
        except TimeoutError as error:
            return {"pending":str(error)}
    if operation in ("install","observe"):
        service = container_service(host, "flow") if container else None
        runtime=SlotRuntime(host,api.call("GET","/hub")["hub"],service)
        profile = host/"batch-callback.json"
        if operation == "install" and profile.is_file() and (callback := read(profile)["callback"]):
            from enroll import reconcile_profile
            component = args[1]
            if read(runtime.root/"candidate.json") != component:
                raise ValueError("batch callback enrollment requires the staged Flow component")
            definition = read(runtime.root/"versions"/component["sha256"]/"patch-maintenance.json")
            reconcile_profile(api,runtime.root/"credentials",definition,{"disposable_callback":{
                **callback,"hub":runtime.hub,"host":str(host)}})
            # The guest's scheduler keeps its database under the runtime root.
            # Point it at the neighboring fixture enrollment without moving
            # the database or changing the reviewed Flow package.
            names = runtime.root/thread.DISPOSABLE_SETUP
            if not names.is_symlink():
                names.symlink_to(Path("..")/thread.DISPOSABLE_SETUP,target_is_directory=True)
            if names.resolve() != runtime.root.parent/thread.DISPOSABLE_SETUP:
                raise ValueError("batch callback inbox escaped the current guest")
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
