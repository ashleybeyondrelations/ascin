"""Reserve an isolated, launcher-managed disposable target for a reviewed case."""
from contextlib import closing, contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tempfile

from runtime_install import atomic_record, digest, encode, read



class CapacityUnavailable(TimeoutError):
    """No isolated target is available for this deployment yet."""


class ResetPending(TimeoutError):
    """The reservation still holds capacity while its reset is reconciled."""


class Pool:
    def __init__(self, config, template, production, repository):
        self.root = Path(config["root"]).resolve(strict=True)
        self.key = Path(config["approval_key"]).resolve(strict=True)
        self.ports = config["ports"]
        self.container_config = config.get("container")
        self.vm_config = config.get("vm")
        if self.container_config is not None and self.vm_config is not None:
            raise ValueError("select one disposable backend")
        if guest := self.container_config or self.vm_config:
            storage = Path(guest["root"]).resolve(strict=True)
            if any(storage == path or storage.is_relative_to(path) or path.is_relative_to(storage)
                   for path in (production, template, self.root)):
                raise ValueError("guest storage must be separate from target state")
        legacy_enrollment = config.get("utility_enrollment", False)
        self.template, self.repository = template, repository
        if (any(self.root == host or self.root.is_relative_to(host) or host.is_relative_to(self.root)
                for host in (template,production))
                or not isinstance(self.ports,list) or not 1 <= len(self.ports) <= 32
                or any(type(port) is not int or not 1024 <= port <= 65535 for port in self.ports)
                or len(set(self.ports)) != len(self.ports) or type(legacy_enrollment) is not bool):
            raise ValueError("fresh disposable pool needs separate storage and explicit loopback ports")
        self.public = subprocess.check_output(["openssl","pkey","-in",self.key,"-pubout"],timeout=5)
        if (production/"approval.pub").read_bytes() == self.public:
            raise ValueError("fresh disposable targets need a disposable-only approval key")

    @contextmanager
    def locked(self):
        with (self.root/"pool.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    @staticmethod
    def slot(issue, publication):
        return "case-" + digest(encode([issue, publication]))[:36]

    def release_record(self, slot):
        return self.root/(slot+".release.json")

    @staticmethod
    def endpoint_free(port):
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                probe.bind(("127.0.0.1", port))
            except OSError:
                return False
        return True

    def allocations(self):
        """Read under the pool lock, including resets interrupted during deletion."""
        active = {}
        for record in self.root.glob("case-*.release.json"):
            reset = read(record)
            if not reset["released"]:
                active[reset["slot"]] = reset
        for host in self.root.glob("case-*"):
            if host.is_dir() and host.name not in active:
                active[host.name] = {**read(host/"reservation.json"), "port": read(host/"host.json")["port"]}
        return active

    def reservations(self):
        with self.locked():
            return list(self.allocations().values())

    def backend(self):
        if self.container_config is not None:
            config = self.container_config
            return {"container":{"image":config["podman_image"],
                                 "storage":str(Path(config["root"]).resolve())}}
        if self.vm_config is None:
            return {}
        return {"vm":{"image":self.vm_config["image_sha256"],
                      "storage":str(Path(self.vm_config["root"]).resolve())}}

    def verify_backend(self, reservation):
        retained = {key:reservation[key] for key in ("vm", "container") if key in reservation}
        if retained != self.backend():
            raise ValueError("disposable backend differs from the retained reservation")

    def reserve(self, issue, publication, *, expected_slot=None, purpose="case", parent=None):
        if purpose not in ("case", "batch", "rehearsal-peer") or (purpose == "rehearsal-peer") != (parent is not None):
            raise ValueError("unknown disposable reservation purpose")
        slot = self.slot(issue, publication)
        if expected_slot is not None and expected_slot != slot:
            raise ValueError("case reservation differs from the prepared target")
        host = self.root/slot
        with self.locked():
            allocations = None
            if parent is not None:
                allocations = self.allocations()
                if (not isinstance(parent,str) or allocations.get(parent, {}).get("purpose") != "batch"
                        or "released" in allocations[parent]):
                    raise ValueError("rehearsal peer requires an active batch reservation")
            record = self.release_record(slot)
            if record.exists():
                if read(record)["released"]:
                    raise ValueError("the exact disposable reservation has already been reset")
                raise ResetPending("the exact disposable reservation is being reset")
            if host.exists():
                prior = read(host/"reservation.json")
                self.verify_backend(prior)
                if (prior["issue"], prior["publication"], prior["slot"], prior.get("purpose","case"),
                        prior.get("parent")) != (issue, publication, slot, purpose, parent):
                    raise ValueError("disposable reservation belongs to a different case or build")
                return host
            if expected_slot is not None:
                raise ValueError("the exact disposable reservation is missing")
            allocated = (self.allocations() if allocations is None else allocations).values()
            if any(entry["issue"] == issue for entry in allocated):
                raise CapacityUnavailable("this case still holds a reservation for another publication")
            used = {entry["port"] for entry in allocated}
            for port in self.ports:
                if port not in used and self.endpoint_free(port):
                    break
            else:
                raise CapacityUnavailable("all enrolled fresh disposable slots are occupied")
            unit = subprocess.check_output(["systemd-escape","--path","--template=ascin-hub@.service",host],
                                           text=True,timeout=5).strip()
            with tempfile.TemporaryDirectory(dir=self.root) as temporary:
                work = Path(temporary)/"target"
                work.mkdir()
                for entry in ("approvals","artifacts","datasets","releases","launchers"):
                    (work/entry).mkdir()
                shutil.copytree(self.template/"bootstrap",work/"bootstrap")
                (work/"approval.pub").write_bytes(self.public)
                token = os.open(work/"service.token", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(token, "w") as credential:
                    credential.write(secrets.token_hex(32))
                atomic_record(work/"host.json",{"host_id":slot,"hub_id":slot,"repository":str(self.repository),
                                                "port":port,"unit":unit})
                reservation = {"issue":issue,"publication":publication,"slot":slot,**self.backend()}
                if purpose != "case":
                    reservation["purpose"] = purpose
                if parent is not None:
                    reservation["parent"] = parent
                atomic_record(work/"reservation.json",reservation)
                work.rename(host)
                fd = os.open(self.root, os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        return host

    def stage_launcher(self, host, launcher):
        if not re.fullmatch(r"[a-f0-9]{64}",launcher):
            raise ValueError("fresh target needs a confirmed launcher digest")
        selection = host/"launcher-selection.json"
        if selection.exists():
            if read(selection)["default"] != launcher:
                raise ValueError("fresh target has a different launcher.")
            return
        target = host/"launchers"/launcher
        if not target.exists():
            with tempfile.TemporaryDirectory(dir=target.parent) as temporary:
                copied = Path(temporary)/"copy"
                shutil.copytree(self.template/"launchers"/launcher,copied)
                copied.rename(target)
        atomic_record(selection,{"version":1,"default":launcher,"generation":0,"pending":None,"trials":{}})

    def vm(self, host):
        if host.parent != self.root:
            return None
        from vm_slot import Target
        if self.container_config is not None:
            from disposable_container import Guest
            return Target(self.container_config, host, guest_class=Guest)
        if self.vm_config is not None:
            return Target(self.vm_config, host)
        return None

    def initialize(self, host, artifact, schema):
        return self.initialize_dataset(host, self.repository, artifact, schema)

    @staticmethod
    def initialize_dataset(host, repository, artifact, schema, *, in_container=False):
        dataset = host/"datasets"/"fresh"
        if not dataset.exists():
            with tempfile.TemporaryDirectory(dir=dataset.parent) as temporary:
                staged = Path(temporary)
                proc = [] if in_container else ["--proc", "/proc"]
                # The initializer opens the pinned repo and a new SQLite file.
                # It needs no procfs view when already inside the case container.
                subprocess.run(["/usr/bin/bwrap","--unshare-all","--die-with-parent","--new-session",
                    "--ro-bind","/usr","/usr","--symlink","usr/lib","/lib","--symlink","usr/lib64","/lib64",
                    *proc,"--dev","/dev","--ro-bind",repository,repository,
                    "--bind",staged,"/dataset","--ro-bind",host/"artifacts"/artifact,"/candidate",
                    "--chdir","/dataset","/candidate","initialize-disposable",repository,"/dataset"],
                    check=True,capture_output=True,timeout=35,env={"PATH":"/usr/bin:/bin"})
                atomic_record(staged/"dataset.json",{"hub_id":host.name,"dataset_id":"fresh"})
                staged.rename(dataset)
        database = dataset/"coordination.sqlite"
        with closing(sqlite3.connect(database.as_uri()+"?mode=ro",uri=True)) as db:
            if db.execute("PRAGMA user_version").fetchone() != (schema,):
                raise ValueError("fresh dataset schema does not match the reviewed executable")
        with database.open("rb") as stream:
            return hashlib.file_digest(stream,"sha256").hexdigest()

    def release(self, issue, publication, *, reconciled=None, parent=None):
        slot = self.slot(issue, publication)
        host = self.root/slot
        path = self.release_record(slot)
        with self.locked():
            if path.exists():
                reset = read(path)
                self.verify_backend(reset)
                if (reset["issue"], reset["publication"], reset["slot"], reset.get("parent")) != (
                        issue, publication, slot, parent):
                    raise ValueError("reset journal belongs to a different reservation")
                if reset["released"]:
                    if host.exists() or host.is_symlink():
                        raise ValueError("a settled disposable reservation reappeared")
                    return reset
            else:
                prior = read(host/"reservation.json")
                config = read(host/"host.json")
                self.verify_backend(prior)
                if ((prior["issue"], prior["publication"], prior["slot"], config["host_id"], prior.get("parent"))
                        != (issue, publication, slot, slot, parent) or config["port"] not in self.ports):
                    raise ValueError("release requires the exact disposable reservation")
                if prior.get("purpose") == "batch" and any(
                        entry.get("parent") == slot for entry in self.allocations().values()):
                    raise ResetPending("the batch still has active scripted peer reservations")
                if reconciled is not None:
                    reconciled(host)
                reset = {**prior, "port": config["port"], "unit": config["unit"], "released": False}
                if (prior.get("vm") or prior.get("container")) and (host/"vm-instance.json").is_file():
                    reset["instance"] = read(host/"vm-instance.json")
                if (host/"flow/runtime/enrollment.json").exists():
                    reset["flow_service"] = True
                atomic_record(path, reset)
            try:
                if reset.get("vm") or reset.get("container"):
                    if reset.get("container"):
                        from disposable_container import Guest
                        guest = Guest(self.container_config, slot)
                    else:
                        from disposable_vm import Guest
                        guest = Guest(self.vm_config, slot)
                    binding=host/"vm-instance.json"
                    if guest.folder.exists() and binding.exists():
                        self.vm(host).verify_instance()
                    guest.destroy()
                    if host.exists():
                        shutil.rmtree(host)
                    reset = {**reset, "released":True, "baseline":"empty"}
                    atomic_record(path, reset)
                    return reset
                flow = None
                if reset.get("flow_service"):
                    from slot_runtime import SlotService
                    flow = SlotService(host)
                    flow.stop()
                self.verify_stop(reset, request_stop=True)
                if host.exists() or host.is_symlink():
                    shutil.rmtree(host)
                if host.exists() or host.is_symlink():
                    raise ResetPending("the disposable target still exists after reset")
                self.verify_stop(reset)
                if flow is not None and not flow.stopped():
                    raise ResetPending("the disposable Flow service reappeared during reset")
                reset = {**reset, "released": True, "baseline": "empty"}
                atomic_record(path, reset)
            except ResetPending:
                raise
            except (OSError, subprocess.SubprocessError) as error:
                raise ResetPending("disposable stop or reset is unconfirmed: " + str(error)) from error
            return reset

    def verify_stop(self, reset, *, request_stop=False):
        control = ["systemctl", "--user", "--no-ask-password"]
        unit = reset["unit"]
        if request_stop:
            subprocess.run([*control, "stop", unit], check=True, timeout=30)
        if not self.endpoint_free(reset["port"]):
            raise ResetPending("the disposable endpoint is still occupied after stop")
        state = subprocess.run([*control, "show", "--property=ActiveState,MainPID,ControlPID", unit],
                               check=True, capture_output=True, text=True, timeout=5)
        if not {"ActiveState=inactive", "MainPID=0", "ControlPID=0"}.issubset(state.stdout.splitlines()):
            raise ResetPending("systemd has not confirmed the disposable unit stopped")
