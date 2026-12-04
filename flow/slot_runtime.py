"""Use the registered Flow runtime installer on a fresh case reservation."""
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from runtime_install import Installer, Service, atomic_record, digest, encode, package, read


class SlotService(Service):
    def __init__(self, host):
        if not re.fullmatch(r"case-[a-f0-9]{36}", host.name):
            raise ValueError("Flow service needs an exact disposable reservation")
        super().__init__("ascin-flow-" + host.name + ".service")
        self.root = host/"flow"/"runtime"

    def state(self):
        query = subprocess.run(["systemctl", "--user", "--no-ask-password", "show",
                                "--property=LoadState,ActiveState,MainPID,ControlPID", self.unit],
                               capture_output=True, text=True, timeout=5)
        state = dict(line.split("=", 1) for line in query.stdout.splitlines() if "=" in line)
        if state.get("LoadState") != "not-found":
            query.check_returncode()
        return state

    def restart(self):
        if self.state().get("LoadState") != "not-found":
            return super().restart()
        subprocess.run(["systemd-run", "--user", "--quiet", "--collect", "--unit="+self.unit,
                        "--property=Type=exec", "--property=UMask=0077", "--property=KillMode=control-group",
                        "--property=TimeoutStopSec=15s",
                        "/usr/bin/python3", "-IB", self.root/"launch.py", "serve-disposable", self.root],
                       check=True, capture_output=True, timeout=30)

    def stopped(self):
        state = self.state()
        return state.get("LoadState") == "not-found" or (
            state.get("ActiveState") == "inactive" and state.get("MainPID") == "0"
            and state.get("ControlPID") == "0")

    def stop(self):
        if not self.stopped():
            self.command("stop")
        if not self.stopped():
            raise TimeoutError("the disposable Flow service did not stop")


class SlotRuntime:
    def __init__(self, host, hub, service=None):
        self.host, self.hub = host, hub
        self.service = service if service is not None else SlotService(host)
        self.root = host/"flow"/"runtime"

    def stage(self, repository, commit):
        self.root.mkdir(parents=True, mode=0o700, exist_ok=True)
        if self.root.resolve(strict=True) != self.root or self.root.stat().st_mode & 0o077:
            raise ValueError("disposable Flow runtime needs private host-local storage")
        config = {"core":"http://127.0.0.1:"+str(read(self.host/"host.json")["port"]),
                  "token_file":str(self.host/"service.token"), "credentials":str(self.root/"credentials"),
                  "profile":{}, "definition":"patch-maintenance.json"}
        path = self.root/"enrollment.json"
        if path.exists():
            if read(path) != config:
                raise ValueError("Flow installer enrollment differs from the reservation")
        else:
            atomic_record(path, config, private=True)
        launch = self.root/"launch.py"
        if not launch.exists():
            with tempfile.TemporaryDirectory(dir=self.root) as temporary:
                staged = Path(temporary)/"launch.py"
                shutil.copyfile(Path(__file__).with_name("runtime_install.py"), staged)
                staged.replace(launch)
        component = package(repository, commit, self.root/"versions")
        binding = self.root/"candidate.json"
        if binding.exists():
            if read(binding) != component:
                raise ValueError("staged Flow component differs from the reviewed candidate")
        else:
            atomic_record(binding, component)
        return component

    def activation_request(self, transaction, attempt):
        if not re.fullmatch(r"[A-Za-z0-9-]{1,64}",transaction):
            raise ValueError("invalid disposable Core transaction")
        if attempt is None:
            return transaction
        if not re.fullmatch(r"[A-Za-z0-9-]{1,64}",attempt):
            raise ValueError("invalid disposable deployment attempt")
        legacy=self.root/("activation-"+transaction+".json")
        if legacy.is_file() and read(legacy)["phase"] != "rolled-back":
            return transaction
        return "case-flow-"+digest(encode([transaction,attempt]))[:40]

    def install(self, request, component, generation, attempt=None):
        request=self.activation_request(request,attempt)
        installer = Installer(self.root, self.service.unit, self.hub, self.service)
        try:
            installer.activate(request, component["sha256"], generation, fresh=True)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise ValueError("The disposable Flow switch needs reconciliation.") from error
        return self.observe(component, generation)

    def observe(self, component, generation):
        installer = Installer(self.root, self.service.unit, self.hub, self.service)
        if read(self.root/"candidate.json") != component or installer.selected() != component["sha256"]:
            raise ValueError("selected Flow component differs from the retained candidate")
        observed = installer.observe(component["sha256"], generation)
        if observed is None or observed["source"] != component["source"]:
            raise ValueError("serving Flow component differs from the reviewed candidate or is not ready")
        return {"reviewed":component, "serving":{
            key:observed[key] for key in ("component", "source", "hub", "generation", "route")}}
