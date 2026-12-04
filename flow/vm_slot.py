"""Transport a reviewed disposable installation to its leased VM."""
import json
import hashlib
from functools import partial
from types import SimpleNamespace
from pathlib import Path
import subprocess
import tarfile
import tempfile
from urllib.error import HTTPError
from io import BytesIO

from disposable_vm import Guest
from runtime_install import atomic_record, digest, encode, read


SCRIPTED_WORKER_FILES = ("flow_provider.py", "leased_case_worker.py")


class Target:
    def __init__(self, config, host, guest_class=Guest):
        self.host = host
        self.guest = guest_class({**config,"guest_repository":read(host/"host.json")["repository"],
                            "controller_directory":str(Path(__file__).resolve().parent)}, host.name)
        self.base = Path("/var/lib/ascin")
        self.remote = self.base / host.name

    def verify_instance(self):
        lease=read(self.guest.folder/"vm.json")
        identity={key:lease[key] for key in ("image_sha256","instance")}
        if "runtime" in lease:
            identity["runtime"] = lease["runtime"]
        binding=self.host/"vm-instance.json"
        if binding.exists() and read(binding)!=identity:
            raise ValueError("reserved disposable instance identity has changed")
        return identity

    def operation_failure(self, operation, detail, exit_code=None, *, retryable=False):
        identity=self.host/"vm-instance.json"
        failure={"operation":operation,"slot":self.host.name,"exit_code":exit_code,
                 "instance":read(identity) if identity.exists() else None,"detail":detail[-1100:]}
        sha=hashlib.sha256(json.dumps(failure,sort_keys=True).encode()).hexdigest()
        evidence=self.host.parent/"vm-failures"/self.host.name
        evidence.mkdir(parents=True,mode=0o700,exist_ok=True)
        atomic_record(evidence/(sha+".json"),failure,private=True)
        error = TimeoutError if retryable else ValueError
        return error(f"disposable guest {operation} failed ({sha}): {detail.splitlines()[-1][:350]}")

    def rpc(self, operation, *args):
        self.verify_instance()
        # The guest installer can spend 180s enrolling and a further 35s
        # checking the running service before publishing its durable receipt.
        timeout=300 if operation=="install" else 150
        try:
            result = self.guest.run(["/usr/bin/python3","-BEs","/opt/ascin-vm-controller/vm_slot_guest.py",
                                    self.remote,operation],input=json.dumps(args),text=True,
                                    capture_output=True,timeout=timeout,check=False)
        except subprocess.TimeoutExpired as error:
            raise self.operation_failure(operation,f"guest operation timed out after {timeout}s",
                                         retryable=operation.startswith("batch-")) from error
        if result.returncode:
            raise self.operation_failure(operation,result.stderr.strip() or "guest disconnected",result.returncode,
                                         retryable=operation.startswith("batch-") and result.returncode == 255)
        return json.loads(result.stdout)

    def initialize(self, repository, commit, artifact, launcher, schema, *, scripted_worker=None):
        binding = self.host/"vm-instance.json"
        identity = self.guest.folder/"vm.json"
        if binding.exists() and not identity.is_file():
            raise ValueError("reserved disposable instance is missing or has changed")
        if binding.exists():
            self.verify_instance()
        try:
            self.guest.ensure()
        except (OSError,RuntimeError,subprocess.SubprocessError) as error:
            raise self.operation_failure("boot",str(error) or type(error).__name__) from error
        if not binding.exists():
            atomic_record(binding, self.verify_instance())
        revision = {"commit":commit,"artifact":artifact,"launcher":launcher}
        if scripted_worker is not None:
            revision["scripted_worker"] = digest(encode({
                name:digest((scripted_worker/name).read_bytes()) for name in SCRIPTED_WORKER_FILES}))
        if self.guest.run(["test","-f",self.base/"prepared.json"],check=False).returncode:
            with tempfile.TemporaryDirectory() as temporary:
                temp=Path(temporary)
                repo=temp/"repository"
                subprocess.run(["git","init","-q","-b","main",repo], check=True)
                subprocess.run(["git","-C",repo,"fetch","-q","--no-tags","--depth=1",repository,commit], check=True)
                subprocess.run(["git","-C",repo,"reset","--hard","-q",commit],check=True)
                subprocess.run(["git","-C",repo,"update-ref","refs/ascin/pins/"+commit,commit],check=True)
                archive=temp/"bootstrap.tar"
                with tarfile.open(archive,"w") as bundle:
                    bundle.add(repo,"repository")
                    for name in ("approval.pub","service.token","host.json","reservation.json","launcher-selection.json",
                                 "bootstrap","launchers/"+launcher,"artifacts/"+artifact,"releases"):
                        bundle.add(self.host/name,self.host.name+"/"+name)
                    if scripted_worker is not None:
                        for name in SCRIPTED_WORKER_FILES:
                            bundle.add(scripted_worker/name,self.host.name+"/scripted-worker/"+name)
                self.guest.push(archive,self.base/"bootstrap.tar")
                self.guest.run(["tar","-xf",self.base/"bootstrap.tar","-C",self.base],timeout=180)
        return self.rpc("initialize",revision,schema)

    def activate(self, request, signature):
        self.guest.push(request,self.base/"request.json")
        self.guest.push(signature,self.base/"request.sig")
        return self.rpc("activate")

    def stage(self, repository, commit):
        return self.rpc("stage",commit)

    def install(self, request, component, generation, attempt=None):
        args=(request,component,generation)
        if attempt is not None:
            args=(*args,attempt)
        return self.rpc("install",*args)

    def observe(self, component, generation):
        return self.rpc("observe",component,generation)

    def call(self, method, path, body=None):
        return self.call_as("api", method, path, body)

    def call_as(self, operation, method, path, body=None):
        status, data=self.rpc(operation,method,path,body)
        if status >= 400:
            raise HTTPError(path,status,"disposable guest API",{},BytesIO(str(data).encode()))
        return data


    def managed_fixture(self):
        return SimpleNamespace(call=partial(self.call_as, "fixture_api"))
