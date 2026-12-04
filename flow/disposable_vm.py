"""Single-use, digest-pinned QEMU guests for installed checks. No host mounts."""
from contextlib import contextmanager
import base64
import gzip
import fcntl
import hashlib
import json
import uuid
import os
from pathlib import Path
import re
import shlex
import shutil
import socket
import subprocess
import tempfile
import time


class Guest:
    def __init__(self, config, slot):
        if not re.fullmatch(r"case-[0-9a-f]{36}", slot):
            raise ValueError("invalid disposable VM reservation")
        self.config = config
        self.root = Path(config["root"]).resolve(strict=True)
        if self.root.stat().st_uid != os.getuid() or self.root.stat().st_mode & 0o077:
            raise ValueError("VM state requires a private operator-owned directory")
        self.folder = self.root / slot
        self.unit = "ascin-case-vm-" + hashlib.sha256(os.fsencode(self.folder)).hexdigest()[:36]
        self.image = Path(config["image"]).resolve(strict=True)
        if not re.fullmatch(r"[0-9a-f]{64}", config["image_sha256"]):
            raise ValueError("expected a pinned VM image SHA-256")

    @contextmanager
    def lock(self):
        with (self.root / (self.unit + ".lock")).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def systemd(self):
        result = subprocess.run(["systemctl", "--user", "show", self.unit + ".service",
                                 "--property=LoadState,ActiveState,MainPID,ControlPID"],
                                text=True, capture_output=True, timeout=10)
        state = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
        if state.get("LoadState") != "not-found":
            result.check_returncode()
        return state

    def ensure(self):
        with self.lock():
            state = self.systemd()
            start = state.get("LoadState") == "not-found" or state["ActiveState"] in ("inactive","failed")
            if start:
                if self.config.get("accel", "kvm") == "kvm":
                    # QEMU would otherwise exit before its control socket is ready.
                    # Check from the account that will own the guest.
                    try:
                        with open("/dev/kvm", "rb+", buffering=0) as device:
                            os.close(fcntl.ioctl(device, 0xAE01, 0))  # Linux KVM_CREATE_VM
                    except OSError as error:
                        raise RuntimeError(f"KVM is unavailable to the disposable worker: {error}") from error
                with self.image.open("rb") as stream:
                    if hashlib.file_digest(stream,"sha256").hexdigest() != self.config["image_sha256"]:
                        raise ValueError("disposable VM base image digest differs")
            if not self.folder.exists():
                if not start:
                    raise ValueError("running disposable VM lost its reservation directory")
                self.initialize()
            lease = json.loads((self.folder / "vm.json").read_text())
            if lease["image_sha256"] != self.config["image_sha256"]:
                raise ValueError("VM image differs from the retained reservation")
            if start:
                self.start(lease)
            else:
                self.save_port(lease)
        end = time.monotonic() + self.config.get("boot_timeout", 240)
        while time.monotonic() < end:
            try:
                ready = self.run(["test", "-f", "/var/lib/ascin/ready"], check=False,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
                if ready.returncode == 0:
                    return
            except subprocess.TimeoutExpired:
                pass
            state = self.systemd()
            if state.get("LoadState") == "not-found" or state.get("ActiveState") in ("failed", "inactive"):
                raise RuntimeError("disposable VM exited before its SSH readiness check")
            time.sleep(2)
        raise TimeoutError("disposable VM boot has not confirmed provisioned SSH access")

    def start(self, lease):
        # QEMU selects an available forwarding port at bind time. Read it from
        # the guest's private QMP socket so concurrent guests cannot collide.
        cfg = self.config
        accel = cfg.get("accel", "kvm")
        if accel not in ("kvm", "tcg"):
            raise ValueError("unsupported QEMU accelerator")
        qemu = cfg.get("qemu", "qemu-system-x86_64")
        firmware = ["-L", cfg["firmware_directory"]] if "firmware_directory" in cfg else []
        command = [qemu, *firmware, "-accel", accel, "-cpu", "host" if accel=="kvm" else "max",
                   "-nodefaults", "-no-reboot", "-display", "none", "-monitor", "none",
                   "-qmp", "unix:qmp.sock,server=on,wait=off",
                   "-serial", "file:"+str(self.folder/"console.log"),
                   "-m", str(int(cfg.get("memory_mib",4096))), "-smp", str(int(cfg.get("cpus",2))),
                   "-drive","file="+str(self.folder/"disk.qcow2")+",if=virtio,format=qcow2",
                   "-drive","file="+str(self.folder/"seed.iso")+",if=virtio,format=raw,readonly=on",
                   "-netdev", "user,id=lan,restrict=on,hostfwd=tcp:127.0.0.1:0-:22",
                   "-device","virtio-net-pci,netdev=lan","-device","virtio-rng-pci"]
        command[0] = shutil.which(qemu) or qemu
        (self.folder/"qmp.sock").unlink(missing_ok=True)
        subprocess.run(["systemd-run","--user","--quiet","--collect","--unit",self.unit,
                        "--working-directory",self.folder,
                        "--property=Type=exec","--property=UMask=0077","--",*command],
                       check=True, timeout=20)

        self.save_port(lease)

    def save_port(self, lease):
        port = self.forwarded_port()
        updated = self.folder/"vm.next"
        updated.write_text(json.dumps({**lease, "port":port}))
        updated.replace(self.folder/"vm.json")

    def forwarded_port(self):
        # UNIX paths are limited to 108 bytes. Address the enrolled directory
        # via a local fd so long workspace paths remain usable.
        fd = os.open(self.folder, os.O_DIRECTORY)
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(10)
                for attempt in range(60):
                    try:
                        sock.connect(f"/proc/self/fd/{fd}/qmp.sock")
                        break
                    except (FileNotFoundError, ConnectionRefusedError):
                        if attempt == 59:
                            raise
                        time.sleep(.25)
                with sock.makefile("rwb", buffering=0) as wire:
                    if "QMP" not in json.loads(wire.readline()):
                        raise ValueError("disposable VM monitor did not identify itself")
                    for command in ({"execute":"qmp_capabilities"},
                                    {"execute":"human-monitor-command","arguments":{"command-line":"info usernet"}}):
                        wire.write(json.dumps(command).encode()+b"\n")
                        reply = json.loads(wire.readline())
                        while "event" in reply:
                            reply = json.loads(wire.readline())
                        if "return" not in reply:
                            raise ValueError("disposable VM monitor could not report its SSH endpoint")
                    match = re.search(r"TCP\[HOST_FORWARD\]\s+\d+\s+127\.0\.0\.1\s+(\d+)\s+\S+\s+22\b", reply["return"])
                    if not match:
                        raise ValueError("disposable VM has no loopback SSH forwarding rule")
                    return int(match.group(1))
        finally:
            os.close(fd)

    def initialize(self):
        cfg = self.config
        img=cfg.get("qemu_img","qemu-img")
        info=json.loads(subprocess.check_output([img,"info","--output=json",self.image],timeout=20))
        if info["format"] != "qcow2" or info.get("backing-filename") or info.get("encrypted"):
            raise ValueError("VM base must be a standalone qcow2 image")
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            folder=Path(tmp)/"guest"
            folder.mkdir(mode=0o700)
            for name in ("client","host"):
                subprocess.run(["ssh-keygen","-q","-t","ed25519","-N","","-f",folder/name],check=True)
            host_public=(folder/"host.pub").read_text().strip()
            user_public=(folder/"client.pub").read_text().strip()
            users=[{"name":"ascin","shell":"/bin/bash",
                    "ssh_authorized_keys":[user_public]}]
            setup={"users":users,"ssh_pwauth":False,"disable_root":True,
                   "ssh_keys":{"ed25519_private":(folder/"host").read_text(),"ed25519_public":host_public},
                   "runcmd":[["install","-d","-o","ascin","-g","ascin","-m","700","/var/lib/ascin"],
                             ["loginctl","enable-linger","ascin"],["touch","/var/lib/ascin/ready"]]}
            # The guest worker has no sudo. Its target-side receiver comes from
            # the controller distribution and is installed by cloud-init as root.
            controller = cfg.get("controller_directory")
            if controller:
                files = []
                for source in sorted(Path(controller).iterdir()):
                    if source.is_file() and source.suffix in (".py",".json"):
                        files.append({"path":"/opt/ascin-vm-controller/"+source.name,
                                      "owner":"root:root","permissions":"0444","encoding":"gzip+base64",
                                      "content":base64.b64encode(gzip.compress(source.read_bytes())).decode()})
                setup["write_files"] = files
            repository = cfg.get("guest_repository")
            if repository:
                path = Path(repository)
                if not path.is_absolute() or ".." in path.parts or len(path.parts) < 3 or path.parts[1] not in (
                        "home","srv","opt","mnt","media","tmp","workspace"):
                    raise ValueError("guest repository must be an enrolled workspace path")
                setup["runcmd"].insert(0, ["install","-d","-o","ascin","-g","ascin","-m","700",str(path)])
            instance = str(uuid.uuid4())
            user=Path(tmp)/"user-data"
            user.write_text("#cloud-config\n"+json.dumps(setup))
            meta=Path(tmp)/"meta-data"
            meta.write_text(json.dumps({"instance-id":instance,"local-hostname":"ascin-disposable"}))
            localds = cfg.get("cloud_localds","cloud-localds")
            env = os.environ.copy()
            if Path(localds).is_absolute():
                env["PATH"] = str(Path(localds).parent) + os.pathsep + env.get("PATH",os.defpath)
            subprocess.run([localds,folder/"seed.iso",user,meta],check=True,env=env)
            subprocess.run([img,"create","-q","-f","qcow2","-F","qcow2","-b",self.image,
                            folder/"disk.qcow2",cfg.get("disk_size","32G")],check=True)
            (folder/"host").unlink()
            (folder/"known_hosts").write_text(self.unit+" "+host_public+"\n")
            (folder/"vm.json").write_text(json.dumps({"image_sha256":cfg["image_sha256"],"instance":instance}))
            folder.rename(self.folder)

    def run(self, argv, **kwargs):
        lease=json.loads((self.folder/"vm.json").read_text())
        ssh=["ssh","-F","/dev/null","-o","BatchMode=yes","-o","IdentitiesOnly=yes",
             "-o","ConnectTimeout=10","-o","StrictHostKeyChecking=yes","-o","GlobalKnownHostsFile=/dev/null",
             "-o","UserKnownHostsFile="+str(self.folder/"known_hosts"),"-o","HostKeyAlias="+self.unit,
             "-p",str(lease["port"]),"-i",str(self.folder/"client"),"ascin@127.0.0.1",
             shlex.join([str(s) for s in argv])]
        kwargs.setdefault("check",True)
        return subprocess.run(ssh,**kwargs)

    def push(self, local_file, guest_path):
        """Install a controller-selected file atomically after a successful upload."""
        cmd = """
import os
from pathlib import Path
import shutil
import sys
import tempfile
destination = Path(sys.argv[1])
with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as staged:
    try:
        shutil.copyfileobj(sys.stdin.buffer, staged)
        staged.flush()
        os.replace(staged.name, destination)
    finally:
        Path(staged.name).unlink(missing_ok=True)
"""
        with Path(local_file).open("rb") as src:
            self.run(["python3","-c",cmd,guest_path],stdin=src,timeout=240)

    def destroy(self):
        with self.lock():
            state=self.systemd()
            if state.get("LoadState") != "not-found":
                subprocess.run(["systemctl","--user","stop",self.unit],check=True,timeout=40)
                state=self.systemd()
            if state.get("LoadState") != "not-found" and (
                    state.get("ActiveState"),state.get("MainPID"),state.get("ControlPID")) != ("inactive","0","0"):
                raise TimeoutError("VM stop has not settled")
            if self.folder.exists():
                shutil.rmtree(self.folder)
            if self.folder.exists():
                raise TimeoutError("VM disk deletion has not settled")
