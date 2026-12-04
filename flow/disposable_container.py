"""A durable per-case Podman guest with a pinned image and private case volumes."""
from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import uuid

from container_isolation import podman_namespace_options, verify_nested_container
from runtime_install import atomic_record, digest, encode, package, read, verify


# PID 1 reaps children from case services and exits on the engine stop signal.
INIT = """import os, signal
def reap(*_):
    try:
        while os.waitpid(-1, os.WNOHANG)[0]:
            pass
    except ChildProcessError:
        pass
signal.signal(signal.SIGCHLD, reap)
signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
while True:
    signal.pause()
"""


def stage_controller(directory, destination):
    with tempfile.TemporaryDirectory() as temporary:
        if (directory / "component.json").is_file():
            expected = digest(encode(read(directory / "component.json")))
            if re.fullmatch(r"[0-9a-f]{64}", directory.name) and expected != directory.name:
                raise ValueError("installed Flow controller differs from its enrolled component")
        else:
            # A development receiver can be launched from its Git checkout.
            # Package the selected commit through the ordinary Flow installer.
            repository = directory.parent
            if directory.name != "flow" or not (repository / ".git").exists():
                raise ValueError("case controller requires an installed Flow component or its Git checkout")
            commit = subprocess.check_output(["git", "-C", repository, "rev-parse", "HEAD"], text=True).strip()
            expected = package(repository, commit, Path(temporary))["sha256"]
            directory = Path(temporary) / expected
        manifest = verify(directory, expected)
        destination.mkdir(mode=0o700)
        for name in [*manifest["files"], "component.json"]:
            shutil.copyfile(directory / name, destination / name)
            (destination / name).chmod(0o444)
        verify(destination, expected)


class Guest:
    def __init__(self, config, slot):
        if not re.fullmatch(r"case-[0-9a-f]{36}", slot):
            raise ValueError("invalid disposable container reservation")
        self.root = Path(config["root"]).resolve(strict=True)
        if self.root.stat().st_uid != os.getuid() or self.root.stat().st_mode & 0o077:
            raise ValueError("container state requires a private operator-owned directory")
        self.image = config["podman_image"]
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", self.image):
            raise ValueError("disposable container requires a pinned local Podman image")
        binary = config.get("podman", "/usr/bin/podman")
        if os.geteuid() == 0 or not Path(binary).is_absolute():
            raise ValueError("disposable container requires an unprivileged account and an absolute Podman path")
        self.engine = [binary, "--remote=false"]
        self.folder = self.root / slot
        self.record = self.folder / "vm.json"
        self.config = config
        self.name = "ascin-case-" + hashlib.sha256(os.fsencode(self.folder)).hexdigest()[:36]
        self.repository = Path(config.get("guest_repository", "/workspace/ascin"))
        if (not self.repository.is_absolute() or len(self.repository.parts) < 3 or ".." in self.repository.parts
                or self.repository.parts[1] not in ("home", "srv", "opt", "mnt", "media", "tmp", "workspace")
                or "," in str(self.repository) or ":" in str(self.repository)
                or any(self.repository.is_relative_to(prefix) for prefix in
                       ("/opt/ascin-vm-controller", "/opt/ascin-toolchain"))):
            raise ValueError("guest repository must be an enrolled workspace path")

    @contextmanager
    def locked(self):
        with (self.root / (self.name + ".lock")).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def control(self, args, **kwargs):
        kwargs.setdefault("check", True)
        kwargs.setdefault("timeout", 30)
        return subprocess.run([*self.engine, *args], **kwargs)

    def text(self, args):
        return self.control(args, capture_output=True, text=True).stdout.strip()

    def exists(self, kind, name):
        result = self.control([kind, "exists", name], check=False)
        if result.returncode == 1:
            return False
        result.check_returncode()
        return True

    def volume(self, suffix, lease, create):
        name = self.name + "-" + suffix
        if not self.exists("volume", name):
            if not create:
                return None
            self.control(["volume", "create", "--label", "ascin.instance=" + lease["reservation"], name],
                         stdout=subprocess.DEVNULL)
        label = self.text(["volume", "inspect", "--format", '{{index .Labels "ascin.instance"}}', name])
        if label != lease["reservation"]:
            raise ValueError("disposable container volume belongs to another reservation")
        return name

    def inspect(self, lease):
        info = self.text(["container", "inspect", "--format",
                          '{{.Id}} {{index .Config.Labels "ascin.instance"}} {{.State.Status}}', self.name]).split()
        if (len(info) != 3 or not re.fullmatch(r"[0-9a-f]{64}", info[0])
                or info[1] != lease["reservation"] or lease.get("instance", info[0]) != info[0]):
            raise ValueError("disposable container identity differs from its reservation")
        return info[0], info[2]

    def save(self, lease):
        atomic_record(self.record, lease, private=True)

    def ensure(self):
        with self.locked():
            self.control(["unshare", "/usr/bin/true"])
            if self.text(["info", "--format", "{{.Host.Security.Rootless}}"]) != "true":
                raise ValueError("disposable requires a local rootless Podman engine")
            if self.text(["image", "inspect", "--format", "{{.Id}}", self.image]).removeprefix("sha256:") != self.image[7:]:
                raise ValueError("disposable engine resolved another image")
            self.folder.mkdir(mode=0o700, exist_ok=True)
            if not self.record.exists():
                self.save({"image_sha256":self.image[7:], "reservation":str(uuid.uuid4()),
                           "repository":str(self.repository)})
            lease = read(self.record)
            if lease["image_sha256"] != self.image[7:] or lease["repository"] != str(self.repository):
                raise ValueError("disposable container enrollment differs from the reservation")
            exists = self.exists("container", self.name)
            if not exists and lease.get("instance"):
                raise ValueError("reserved disposable container is missing")
            if not exists:
                self.create(lease)
            identity, status = self.inspect(lease)
            starting = status != "running"
            if starting:
                self.control(["start", identity], stdout=subprocess.DEVNULL)
            if starting or not lease.get("instance"):
                self.control(["exec", identity, "sh", "-ec",
                              'umask 077; cache=/var/lib/ascin/home/.cargo; mkdir -p "$cache" /tmp/ascin-runtime; '
                              'if test -d /opt/ascin-toolchain/cargo/registry && ! test -d "$cache/registry"; then '
                              'rm -rf "$cache/registry.preparing"; cp -R /opt/ascin-toolchain/cargo/registry '
                              '"$cache/registry.preparing"; mv "$cache/registry.preparing" "$cache/registry"; fi'])
                # Only the outer reservation can see its host-side metadata.
                self.probe(identity)
            lease["instance"] = identity
            self.save(lease)

    def probe(self, identity):
        def run(argv, **kwargs):
            return self.control(["exec", identity, *argv], **kwargs)
        verify_nested_container(run, 30, self.folder)

    def create(self, lease):
        graph = Path(self.text(["info", "--format", "{{.Store.GraphRoot}}"]))
        # A single-ID rootless account cannot remap an entire OCI layer. The
        # read-only rootfs remains the exact image inspected above.
        if "layer" not in lease:
            layer = Path(self.text(["unshare", *self.engine, "image", "mount", self.image]))
            if not layer.is_absolute() or ".." in layer.parts or graph not in layer.parents:
                raise ValueError("Podman image mount is outside its store")
            lease["layer"] = str(layer)
            self.save(lease)
        controller = self.folder / "controller"
        # Retain only the installed controller files, binding the same private
        # snapshot on every restart. Deployment files and credentials stay out.
        if not controller.exists():
            staged = self.folder / "controller.next"
            if staged.exists():
                shutil.rmtree(staged)
            directory = Path(self.config.get("controller_directory", Path(__file__).parent)).resolve(strict=True)
            stage_controller(directory, staged)
            staged.rename(controller)
        data = self.volume("data", lease, create=True)
        repo = self.volume("repo", lease, create=True)
        self.control(["create", "--name", self.name, "--label", "ascin.instance=" + lease["reservation"],
                      "--network=none", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
                      "--http-proxy=false", "--uidmap=1000:0:1", "--gidmap=1000:0:1", "--user=1000:1000",
                      "--memory=4g", "--pids-limit=512", "--stop-timeout=2",
                      "--volume", data + ":/var/lib/ascin:rw,nocopy,nodev,nosuid",
                      "--volume", repo + ":" + str(self.repository) + ":rw,nocopy,nodev,nosuid",
                      "--volume", str(controller) + ":/opt/ascin-vm-controller:ro,nodev,nosuid",
                      "--tmpfs", "/tmp:rw,exec,nosuid,nodev,mode=1777,size=1g",
                      *podman_namespace_options(), "--rootfs", lease["layer"], "/usr/bin/python3", "-IB", "-c", INIT],
                     stdout=subprocess.DEVNULL)

    def run(self, argv, **kwargs):
        identity = read(self.record)["instance"]
        if not re.fullmatch(r"[0-9a-f]{64}", identity):
            raise ValueError("disposable container receipt lacks its engine identity")
        command = ["exec"]
        if kwargs.get("stdin") is not None or kwargs.get("input") is not None:
            command.append("-i")
        command.extend([identity, "/usr/bin/env", "-i", "HOME=/var/lib/ascin/home", "LC_ALL=C",
                        "PATH=/usr/local/bin:/usr/bin:/bin", "XDG_RUNTIME_DIR=/tmp/ascin-runtime",
                        "CARGO_HOME=/var/lib/ascin/home/.cargo", "ASCIN_DISPOSABLE_RUNTIME=container",
                        "CARGO_NET_OFFLINE=true", *map(str, argv)])
        return self.control(command, **kwargs)

    def push(self, local_file, guest_path):
        # A killed upload leaves the previous file in place.
        script = """import os,pathlib,shutil,sys,tempfile
dest=pathlib.Path(sys.argv[1])
with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as tmp:
    try:
        shutil.copyfileobj(sys.stdin.buffer,tmp); tmp.flush(); os.fsync(tmp.fileno())
        os.replace(tmp.name,dest)
    finally:
        pathlib.Path(tmp.name).unlink(missing_ok=True)
"""
        with Path(local_file).open("rb") as source:
            self.run(["python3", "-IB", "-c", script, guest_path], stdin=source, timeout=240)

    def destroy(self):
        with self.locked():
            if not self.record.exists():
                if self.folder.exists():
                    raise ValueError("disposable container is missing its reservation")
                return
            lease = read(self.record)
            if self.exists("container", self.name):
                identity, _ = self.inspect(lease)
                self.control(["rm", "--force", identity], stdout=subprocess.DEVNULL)
            for suffix in ("repo", "data"):
                volume = self.volume(suffix, lease, create=False)
                if volume:
                    self.control(["volume", "rm", volume], stdout=subprocess.DEVNULL)
            if "layer" in lease:
                # The lease owns one image-mount reference, even if container
                # creation stopped before assigning a container ID.
                self.control(["unshare", *self.engine, "image", "unmount", "sha256:" + lease["image_sha256"]],
                             stdout=subprocess.DEVNULL)
                del lease["layer"]
                self.save(lease)
            shutil.rmtree(self.folder)
