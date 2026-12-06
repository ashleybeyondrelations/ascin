"""Install a digest-addressed Flow runtime independently of the Flow process."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
import fcntl


ENROLLMENT_CATALOGS = ("examples/maintenance-profiles.json","examples/maintenance-role-briefs.json")


UTILITY_PATH = "utilities/ascin_rehearsal/"
COMPONENT_PATHS = (":(glob)flow/*.py", ":(glob)flow/*.json",
                   ":(glob)utilities/ascin_rehearsal/*.py", *ENROLLMENT_CATALOGS)


def enrolled_command(program):
    """Run installed Python drivers even when the signed package is stored data-only."""
    if Path(program).suffix == ".py" and not os.access(program, os.X_OK):
        return [sys.executable, "-B", program]
    return [program]


def changed(repository, base, candidate):
    for commit in (base, candidate):
        if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
            raise ValueError("Flow change detection needs exact reviewed commits")
    env = {key:value for key,value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
    result = subprocess.run(["git", "-C", repository, "diff", "--quiet", "--no-ext-diff",
                             base, candidate, "--", *COMPONENT_PATHS],
                            env=env, capture_output=True, timeout=20)
    if result.returncode != 1:
        result.check_returncode()
    return result.returncode == 1


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def read(path):
    return json.loads(path.read_text())


def atomic_record(path, value, *, private=False):
    with tempfile.TemporaryDirectory(dir=path.parent) as folder:
        temporary = Path(folder)/"record"
        with temporary.open("wb") as output:
            if private:
                os.fchmod(output.fileno(), 0o600)
            output.write(encode(value))
            output.flush()
            os.fsync(output.fileno())
        temporary.replace(path)
    fd = os.open(path.parent,os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def validate_files(files):
    if (not 1 <= len(files) <= 96 or "ascin_flow.py" not in files or "component.json" in files
            or any(not re.fullmatch(r"(?:ascin_rehearsal/)?[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*\.(?:py|json)", name)
                   for name in files)):
        raise ValueError("Flow component needs its entry point and supported Python or JSON utility files")
    if "utility_runtime.py" in files and "ascin_rehearsal/__init__.py" not in files:
        raise ValueError("Flow utility compatibility entries require their owned utility package")


def package(repository, commit, destination):
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}",commit):
        raise ValueError("Flow runtime needs an exact Git source commit")
    env = {key:value for key,value in os.environ.items() if not key.startswith(("ASCIN_","GIT_"))}
    env.update(GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")

    def git(*args):
        return subprocess.check_output(["git","-C",repository,*args],env=env,timeout=20)

    files = {}
    for item in git("ls-tree","-rz",commit,"--","flow/",UTILITY_PATH,*ENROLLMENT_CATALOGS).split(b"\0"):
        if not item:
            continue
        meta, name = item.decode().split("\t",1)
        mode, kind, oid = meta.split()
        if not name.endswith((".py",".json")):
            continue
        if kind != "blob" or mode not in ("100644","100755"):
            raise ValueError("Flow component paths must be ordinary tracked files")
        key = (Path(name).name if name in ENROLLMENT_CATALOGS else
               "ascin_rehearsal/" + name.removeprefix(UTILITY_PATH) if name.startswith(UTILITY_PATH) else
               name.removeprefix("flow/"))
        if key in files:
            raise ValueError("Flow runtime duplicates an enrollment catalog")
        files[key] = oid
    validate_files(files)
    if "enroll.py" in files and any(Path(name).name not in files for name in ENROLLMENT_CATALOGS):
        raise ValueError("Flow enrollment runtime requires both tracked catalogs")
    destination.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination) as folder:
        temp = Path(folder)
        hashes = {}
        total = 0
        for name, oid in files.items():
            size = int(git("cat-file","-s",oid))
            total += size
            if total > 2 * 1024 * 1024:
                raise ValueError("Flow component exceeds its size limit")
            body = git("cat-file","blob",oid)
            if len(body) != size:
                raise ValueError("Flow component object changed while packaging")
            (temp/name).parent.mkdir(parents=True, exist_ok=True)
            (temp/name).write_bytes(body)
            hashes[name] = digest(body)
        manifest = {"version":2 if any("/" in name for name in hashes) else 1,"source":commit,"files":hashes}
        sha = digest(encode(manifest))
        (temp/"component.json").write_bytes(encode(manifest))
        target = destination/sha
        if not target.exists():
            temp.rename(target)
        verify(target,sha)
    return {"source":commit,"sha256":sha}


def verify(directory, expected):
    manifest = read(directory/"component.json")
    if (manifest["version"] not in (1, 2) or digest(encode(manifest)) != expected
            or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}",manifest["source"])):
        raise ValueError("Flow runtime manifest differs from the requested component")
    files = manifest["files"]
    if manifest["version"] == 1 and any("/" in name for name in files):
        raise ValueError("nested utility files require Flow component version 2")
    validate_files(files)
    for name, sha in files.items():
        path = directory/name
        if (path.is_symlink() or path.parent.is_symlink() or path.stat().st_size > 2 * 1024 * 1024 or digest(path.read_bytes()) != sha):
            raise ValueError("Flow runtime file differs from the requested component")
    return manifest


def health(entry, path, hub, route):
    directory = Path(entry).resolve(strict=True).parent
    manifest = read(directory/"component.json")
    sha = digest(encode(manifest))
    verify(directory,sha)
    atomic_record(path,{"pid":os.getpid(),"component":sha,"source":manifest["source"],
                        "hub":hub["hub"],"generation":hub["generation"],"route":route})


class Service:
    def __init__(self, unit):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.@-]*\.service",unit):
            raise ValueError("Flow runtime target needs an enrolled service unit")
        self.unit = unit

    def command(self, verb, *args):
        return subprocess.check_output(["systemctl","--user","--no-ask-password",verb,self.unit,*args],
                                       text=True,timeout=30).strip()

    def restart(self):
        self.command("restart")

    def stop(self):
        self.command("stop")

    def pid(self):
        return int(self.command("show","--property=MainPID","--value"))


class Installer:
    def __init__(self, root, unit, hub, service=None):
        self.root = Path(root).resolve(strict=True)
        self.versions = self.root/"versions"
        self.versions.mkdir(exist_ok=True)
        self.hub = hub
        self.service = service or Service(unit)

    @contextmanager
    def lock(self):
        with (self.root/"installer.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            yield

    def selected(self):
        current = self.root/"current"
        if not current.is_symlink():
            raise ValueError("enroll the current Flow runtime before updating it")
        selected = current.resolve(strict=True)
        if selected.parent != self.versions:
            raise ValueError("Flow selection is outside the enrolled versions root")
        verify(selected,selected.name)
        return selected.name

    def observe(self, sha, generation):
        expected = verify(self.versions/sha,sha)
        try:
            result = read(self.root/"health.json")
        except (FileNotFoundError,ValueError):
            return None
        pid = self.service.pid()
        if (pid > 0 and result["pid"] == pid and result["component"] == sha
                and result["source"] == expected["source"] and result["hub"] == self.hub
                and (generation is None or result["generation"] == generation)):
            return result
        return None

    def _switch(self, sha):
        with tempfile.TemporaryDirectory(dir=self.root) as temporary:
            link = Path(temporary)/"current"
            link.symlink_to(self.versions/sha,target_is_directory=True)
            link.replace(self.root/"current")
        self.service.restart()

    def _wait(self, sha, generation):
        end = time.monotonic() + 35
        while time.monotonic() < end:
            evidence = self.observe(sha,generation)
            if evidence is not None:
                return evidence
            time.sleep(.2)
        raise ValueError("Flow service did not confirm the requested runtime")

    def reconcile_enrollment(self, sha):
        """Run the selected package's installer using protected host-local policy.

        The optional profile is owned by deployment configuration. It covers
        externally built releases too: every activation and confirmed replay
        reapplies enrollment before health can acknowledge the requested runtime.
        """
        path = self.root/"enrollment.json"
        if not path.exists():
            return None
        if path.is_symlink() or path.stat().st_mode & 0o077:
            raise ValueError("runtime enrollment configuration must be private")
        config = read(path)
        if set(config) != {"core", "token_file", "credentials", "profile", "definition"}:
            raise ValueError("runtime enrollment configuration fields differ")
        token = Path(config["token_file"]).resolve(strict=True)
        if token.stat().st_mode & 0o077:
            raise ValueError("runtime enrollment control credential must be private")
        directory = self.versions/sha
        manifest = verify(directory, sha)
        if config["definition"] not in manifest["files"] or "enroll.py" not in manifest["files"]:
            raise ValueError("runtime does not package the reviewed enrollment route")
        # A separate process guarantees imports and catalogs come from this
        # digest-addressed package, rather than the invoking installer's version.
        env = {key:value for key,value in os.environ.items() if not key.startswith("ASCIN_")}
        env["ASCIN_TOKEN"] = token.read_text().strip()
        with tempfile.TemporaryDirectory(dir=self.root) as folder:
            profile = Path(folder)/"profile.json"
            profile.write_bytes(encode(config["profile"]))
            profile.chmod(0o600)
            result = subprocess.check_output(["/usr/bin/python3", "-B", directory/"enroll.py",
                config["core"], config["credentials"], "--definition", directory/config["definition"],
                "--profile", profile], env=env, timeout=180, stderr=subprocess.PIPE)
        return json.loads(result)

    def activate(self, request, sha, generation, *, fresh=False):
        if not re.fullmatch(r"[A-Za-z0-9-]{1,64}",request) or not re.fullmatch(r"[a-f0-9]{64}",sha):
            raise ValueError("invalid Flow activation ID or component digest")
        verify(self.versions/sha,sha)
        record = self.root/("activation-"+request+".json")
        with self.lock():
            # Upgrade the existing standalone reader before it starts a component
            # carrying nested utilities. It continues to accept flat components.
            bootstrap = self.root/"launch.py"
            if bootstrap.is_symlink():
                raise ValueError("Flow bootstrap must be an owned ordinary file")
            if bootstrap.is_file() and bootstrap.read_bytes() != Path(__file__).read_bytes():
                with tempfile.TemporaryDirectory(dir=self.root) as folder:
                    staged = Path(folder)/"launch.py"
                    staged.write_bytes(Path(__file__).read_bytes())
                    staged.chmod(0o600)
                    staged.replace(bootstrap)
            selection = self.root/"current"
            current = None if fresh and not selection.exists() and not selection.is_symlink() else self.selected()
            if record.exists():
                attempt = read(record)
                if (attempt["component"],attempt["generation"]) != (sha,generation):
                    raise ValueError("Flow activation ID is already bound")
                if attempt["phase"] == "confirmed":
                    if current != sha:
                        raise ValueError("the previously confirmed Flow runtime is no longer selected")
                    if fresh:
                        self._wait(sha, generation)
                    elif self.observe(sha,generation) is None:
                        raise ValueError("the previously confirmed Flow runtime is no longer serving")
                    self.reconcile_enrollment(sha)
                    return attempt
                if attempt["phase"] == "rolled-back":
                    raise ValueError("Flow activation was rolled back")
            else:
                attempt = {"component":sha,"generation":generation,"previous":current,"phase":"switching"}
                atomic_record(record,attempt)
            if current not in (attempt["previous"],sha):
                raise ValueError("Flow selection changed during activation")
            enrollment = None if fresh else self.reconcile_enrollment(sha)
            try:
                if fresh:
                    enrollment = self.reconcile_enrollment(sha)
                evidence = self.observe(sha,generation) if current == sha else None
                if evidence is None:
                    self._switch(sha)
                    evidence = self._wait(sha,generation)
            except (OSError,ValueError,KeyError,subprocess.SubprocessError):
                if attempt["previous"] is None and fresh:
                    self.service.stop()
                    selection.unlink(missing_ok=True)
                    restored = None
                else:
                    self._switch(attempt["previous"])
                    restored = self._wait(attempt["previous"],None)
                atomic_record(record,{**attempt,"phase":"rolled-back","restored":restored})
                raise
            confirmed = {**attempt,"phase":"confirmed","evidence":evidence}
            if enrollment is not None:
                confirmed["enrollment"] = enrollment
            atomic_record(record,confirmed)
            return confirmed


def serve_disposable(root):
    """Start the selected Flow with only the slot's scoped service credentials."""
    config = read(root/"enrollment.json")
    directory = (root/"current").resolve(strict=True)
    if directory.parent != root/"versions":
        raise ValueError("disposable Flow selection escaped its versions root")
    verify(directory, directory.name)
    env = {"PATH":"/usr/bin:/bin", "ASCIN_FLOW_RUNTIME_STATUS":str(root/"health.json")}
    for variable, name in (("ASCIN_FLOW_TOKEN","flow-route"), ("ASCIN_RECEIVER_TOKEN","flow-receiver")):
        token = root/"credentials"/name
        if token.is_symlink() or token.stat().st_mode & 0o077:
            raise ValueError("disposable Flow service credential must be private")
        env[variable] = token.read_text().strip()
    python = "/usr/bin/python3"
    os.execve(python, [python, "-B", str(directory/"ascin_flow.py"), config["core"],
                       "flow", str(root/"scheduler.sqlite"), str(directory/config["definition"])], env)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command",required=True)
    stage = commands.add_parser("package")
    stage.add_argument("repository",type=Path)
    stage.add_argument("commit")
    stage.add_argument("destination",type=Path)
    activation = commands.add_parser("activate")
    activation.add_argument("root",type=Path)
    activation.add_argument("unit")
    activation.add_argument("hub")
    activation.add_argument("request")
    activation.add_argument("component")
    activation.add_argument("generation",type=int)
    serve = commands.add_parser("serve-disposable")
    serve.add_argument("root",type=Path)
    args = parser.parse_args()
    if args.command == "serve-disposable":
        serve_disposable(args.root.resolve(strict=True))
        return
    if args.command == "package":
        result = package(args.repository,args.commit,args.destination)
    else:
        result = Installer(args.root,args.unit,args.hub).activate(args.request,args.component,args.generation)
    print(encode(result).decode())


if __name__ == "__main__":
    main()
