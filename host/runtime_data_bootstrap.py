"""Run owner data utilities from the verified selected Core's immutable source.

This stable host-private entry point uses only the standard library until every
helper has been verified. Mutable checkout contents never supply executable code.
"""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time

CONTRACT = "host/runtime-data-contract.json"
MAX_FILE = 4*1024*1024
MAX_PACKAGE = 32*1024*1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def checksum(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def owned(path, *, private=False):
    path = Path(path)
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o022,
            "runtime input must be an owned regular file without shared write permission")
    require(not private or not info.st_mode & 0o077, "runtime input must be private")
    return path


def read(path, *, private=False):
    value = json.loads(owned(path, private=private).read_text())
    require(isinstance(value, dict), "runtime record must be an object")
    return value


def durable(path, value):
    path = Path(path)
    fd, name = tempfile.mkstemp(prefix="."+path.name+"-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(encoded(value)+b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        directory = os.open(path.parent, os.O_RDONLY|os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(name):
            os.unlink(name)


@contextmanager
def lock(path):
    fd = os.open(path, os.O_CREAT|os.O_RDWR|getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def git(repository, *args, input=None):
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    return subprocess.check_output(["git", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
        "-C", str(repository), *map(str, args)], input=input, env=env, stderr=subprocess.PIPE, timeout=45)


def selected_source(host):
    """Verify the installed release evidence before accepting its Git source pin."""
    host = Path(host).resolve(strict=True)
    config, journal = read(host/"host.json", private=True), read(host/"journal.json", private=True)
    require(journal.get("version") == 1 and journal.get("hub_id") == config["hub_id"]
            and journal.get("pending") is None, "host selection is pending or belongs to another hub")
    selected = journal["selected"]
    require(selected and selected["host_id"] == config["host_id"] and selected["schema_version"] >= 48,
            "select a compatible schema48+ Core before enabling owner data utilities")
    require(any(tx.get("phase") == "confirmed" and tx.get("target") == selected
                for tx in journal["transactions"].values()), "Core selection has not been confirmed")
    manifest_sha = selected["manifest_sha256"]
    evidence_sha = selected.get("release_evidence_sha256", manifest_sha)
    require(re.fullmatch(r"[a-f0-9]{64}", manifest_sha) and re.fullmatch(r"[a-f0-9]{64}", evidence_sha),
            "invalid selected release digest")
    evidence = host/"releases"/(evidence_sha+".json")
    if not evidence.exists():
        evidence = host/"releases"/(manifest_sha+".json")
    record = read(evidence)
    require(digest(record) == evidence_sha and digest(record["manifest"]) == manifest_sha
            and record["release_id"] == selected["release_id"], "selected release evidence changed")
    manifest = record["manifest"]
    require(manifest["version"] == 1 and manifest["target"] == "linux-x86_64"
            and manifest["schema_version"] == selected["schema_version"]
            and manifest["artifact_sha256"] == selected["artifact_sha256"], "selected release manifest differs")
    require(any(row.get("state") == "succeeded" and row.get("evidence", {}).get("manifest_sha256") == manifest_sha
                and row.get("evidence", {}).get("artifact_sha256") == manifest["artifact_sha256"]
                for row in record["validations"]), "selected release lacks exact-binary validation")
    artifact = host/"artifacts"/manifest["artifact_sha256"]
    require(checksum(owned(artifact)) == manifest["artifact_sha256"], "installed Core executable differs from its selected release")
    repository = Path(config["repository"]).resolve(strict=True)
    source = manifest["source"]
    require(Path(source["repository"]).resolve(strict=True) == repository
            and re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", source["commit"]), "release source is outside the enrolled repository")
    require(git(repository, "rev-parse", source["commit"]+"^{commit}").decode().strip() == source["commit"],
            "selected release source is unavailable in enrolled Git")
    return {"config": config, "selected": selected, "source_commit": source["commit"],
            "repository": str(repository), "release_evidence_sha256": evidence_sha}


class RuntimeBootstrap:
    def __init__(self, host):
        self.host = Path(host).resolve(strict=True)
        self.root = self.host/"runtime-data"
        self.root.mkdir(mode=0o700, exist_ok=True)
        info = self.root.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
                "owner utility runtime directory must be private")
        self.versions = self.root/"versions"
        self.versions.mkdir(mode=0o700, exist_ok=True)
        info = self.versions.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
                "owner utility version directory must be private")

    def policy(self):
        value = read(self.root/"policy.json", private=True)
        require(value["version"] == 1 and Path(value["host"]).resolve() == self.host,
                "owner utility policy belongs to a different host")
        return value

    def files(self, selection):
        repository, commit = Path(selection["repository"]), selection["source_commit"]
        result = {}
        size = 0
        for raw in git(repository, "ls-tree", "-r", "-z", "--full-tree", commit).split(b"\0"):
            if not raw:
                continue
            meta, name = raw.split(b"\t", 1)
            mode, kind, blob = meta.decode("ascii").split()
            name = name.decode("utf-8")
            if not (name.startswith(("src/", "flow/", "examples/", "utilities/ascin_rehearsal/")) or name == CONTRACT):
                continue
            require(kind == "blob" and mode in ("100644", "100755") and ".." not in Path(name).parts,
                    "owner utility source contains a symlink, submodule or unsafe path")
            data = git(repository, "cat-file", "blob", blob)
            size += len(data)
            require(len(data) <= MAX_FILE and size <= MAX_PACKAGE, "owner utility source package exceeds its bounded code budget")
            result[name] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data),
                            "mode": mode, "git_blob": blob}
        require(CONTRACT in result and "flow/job_retirement.py" in result, "selected Core source has no owner utility contract")
        contract = json.loads(git(repository, "show", commit+":"+CONTRACT))
        require(set(contract) == {"version","policy_version","cli_version","minimum_schema","entrypoint"}
                and contract["version"] == 1 and contract["policy_version"] == 2 and contract["cli_version"] == 1
                and type(contract["minimum_schema"]) is int and 48 <= contract["minimum_schema"] <= selection["selected"]["schema_version"]
                and contract["entrypoint"] == "flow/job_retirement.py",
                "selected Core requires a different owner utility bootstrap contract")
        return result

    def verify(self, directory, selection):
        directory = Path(directory)
        require(directory.is_dir() and not directory.is_symlink() and not (directory/"source").is_symlink(),
                "owner utility package path must be a private directory")
        body, signature = owned(directory/"runtime.json", private=True), owned(directory/"runtime.sig", private=True)
        checked = subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", owned(self.host/"approval.pub"),
            "-rawin", "-in", body, "-sigfile", signature], capture_output=True, timeout=10)
        require(checked.returncode == 0, "owner utility package signature is invalid")
        manifest = read(body, private=True)
        require(manifest["version"] == 1 and manifest["policy_version"] == 2 and manifest["source_commit"] == selection["source_commit"]
                and manifest["repository"] == selection["repository"]
                and manifest["host_id"] == selection["config"]["host_id"] and manifest["hub_id"] == selection["config"]["hub_id"],
                "owner utility package belongs to another source, host or hub")
        require(manifest["files"] == self.files(selection), "signed owner utility package differs from selected Git source")
        require({path.name for path in directory.iterdir()} <= {"source", "runtime.json", "runtime.sig", "lease.lock"},
                "owner utility version contains unrelated data; preserve it")
        source = directory/"source"
        require(git(source, "rev-parse", "HEAD").decode().strip() == selection["source_commit"], "owner utility worktree source differs")
        common = Path(git(source, "rev-parse", "--git-common-dir").decode().strip())
        common = (source/common).resolve() if not common.is_absolute() else common.resolve()
        canonical = Path(git(selection["repository"], "rev-parse", "--git-common-dir").decode().strip())
        canonical = (Path(selection["repository"])/canonical).resolve() if not canonical.is_absolute() else canonical.resolve()
        require(common == canonical, "owner utility worktree is outside enrolled Git")
        expected = set(manifest["files"])|{".git"}
        actual = set()
        for path in source.rglob("*"):
            require(not path.is_symlink(), "owner utility worktree contains an unexpected symlink")
            if path.is_file():
                actual.add(path.relative_to(source).as_posix())
        require(actual == expected, "owner utility worktree has missing or unreviewed files")
        for name, item in manifest["files"].items():
            path = owned(source/name, private=True)
            require(not path.stat().st_mode & 0o222 and path.stat().st_size == item["bytes"]
                    and checksum(path) == item["sha256"], "owner utility code differs from the signed package")
        return source, manifest

    def stage(self, *, acquire_lease=False):
        with lock(self.root/"runtime.lock"), lock(self.host/"maintenance.lock"):
            selection = selected_source(self.host)
            policy = self.policy()
            require(Path(policy["repository"]).resolve() == Path(selection["repository"]), "runtime policy names another source repository")
            version = self.versions/selection["source_commit"]
            if not version.exists():
                files = self.files(selection)
                version.mkdir(mode=0o700)
                source = version/"source"
                try:
                    repository, commit = Path(selection["repository"]), selection["source_commit"]
                    git(repository, "worktree", "add", "--detach", "--no-checkout", source, commit)
                    # Set an index-only sparse view, then write raw Git blobs.
                    # Checkout hooks, filters and mutable working-tree files never
                    # get an opportunity to supply executable helper contents.
                    git(source, "read-tree", "--reset", commit)
                    names = git(repository, "ls-tree", "-r", "-z", "--name-only", commit)
                    git(source, "update-index", "--skip-worktree", "-z", "--stdin", input=names)
                    git(source, "update-index", "--no-skip-worktree", "-z", "--stdin",
                        input=b"".join(name.encode()+b"\0" for name in sorted(files)))
                    for name, item in files.items():
                        path = source/name
                        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                        with path.open("xb") as stream:
                            stream.write(git(repository, "cat-file", "blob", item["git_blob"]))
                            stream.flush()
                            os.fsync(stream.fileno())
                        path.chmod(0o500 if item["mode"] == "100755" else 0o400)
                    owned(source/".git").chmod(0o400)
                    manifest = {"version": 1, "policy_version": 2, "source_commit": commit,
                        "repository": str(repository), "host_id": selection["config"]["host_id"],
                        "hub_id": selection["config"]["hub_id"], "created_ms": int(time.time()*1000), "files": files}
                    durable(version/"runtime.json", manifest)
                    subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey",
                        owned(self.host/"keys/approval.pem", private=True), "-in", version/"runtime.json",
                        "-out", version/"runtime.sig"], capture_output=True, check=True, timeout=10)
                    (version/"runtime.sig").chmod(0o600)
                except BaseException:
                    if source.exists():
                        git(selection["repository"], "worktree", "remove", "--force", source)
                    shutil.rmtree(version)
                    raise
            source, manifest = self.verify(version, selection)
            require(selected_source(self.host) == selection, "selected Core changed during owner utility staging")
            previous = read(self.root/"selection.json", private=True) if (self.root/"selection.json").exists() else None
            now = int(time.time())
            switched = not previous or previous["source_commit"] != selection["source_commit"]
            retained = {"version": 1, "source_commit": selection["source_commit"], "runtime_source": str(source),
                "selected": selection["selected"], "manifest_sha256": checksum(version/"runtime.json"),
                "selected_unix": now if switched else previous["selected_unix"],
                "previous": previous["source_commit"] if switched and previous else previous.get("previous") if previous else None}
            durable(self.root/"selection.json", retained)
            if acquire_lease:
                self.lease_fd = os.open(version/"lease.lock", os.O_CREAT|os.O_RDWR|getattr(os, "O_NOFOLLOW", 0), 0o600)
                fcntl.flock(self.lease_fd, fcntl.LOCK_SH|fcntl.LOCK_NB)
                os.set_inheritable(self.lease_fd, True)
            retained["holds"] = self.prune(retained, selection)
            durable(self.root/"selection.json", retained)
            return source, selection

    def prune(self, retained, selection):
        settings_path = self.host/"runtime-settings.json"
        settings = read(settings_path, private=True).get("storage", {}) if settings_path.exists() else {}
        seconds, count = settings.get("rollback_seconds", 86400), settings.get("rollback_count", 1)
        require(type(seconds) is int and 0 <= seconds <= 31*86400 and type(count) is int and count in (0, 1), "invalid owner utility rollback budget")
        keep = {retained["source_commit"]}
        if count and time.time()-retained["selected_unix"] < seconds and retained.get("previous"):
            keep.add(retained["previous"])
        holds = []
        for version in self.versions.iterdir():
            if version.name in keep:
                continue
            try:
                require(re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", version.name) and version.is_dir() and not version.is_symlink(),
                        "unexpected owner utility version; preserve and inspect it")
                old = {**selection, "source_commit": version.name}
                self.verify(version, old)
                with lock(version/"lease.lock"):
                    # Only verified code without a running caller is collectible.
                    # Archives/job data are outside this dedicated directory.
                    git(selection["repository"], "worktree", "remove", "--force", version/"source")
                    shutil.rmtree(version)
            except (ValueError, OSError) as error:
                holds.append({"consumer": version.name, "reason": str(error),
                              "release": "running caller exits or unrelated data is reconciled"})
        return holds

    def command(self, mode, *, acquire_lease=False):
        require(mode in ("--automatic", "--apply"), "unsupported owner utility invocation")
        source, selection = self.stage(acquire_lease=acquire_lease)
        policy = self.policy()
        command = [sys.executable, "-B", "-s", "-E", str(source/"flow/job_retirement.py"), str(self.host),
            "--source", selection["repository"], "--runtime-source", str(source), "--backup-root", policy["backup_root"]]
        for writer in policy.get("writers", []):
            require(re.fullmatch(r"[A-Za-z0-9_.@\\-]+\.service", writer) and not writer.startswith("-"), "invalid writer service")
            command.extend(("--writer", writer))
        command.append(mode)
        return command, source

    def execute(self, mode):
        command, source = self.command(mode, acquire_lease=True)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("ASCIN_", "PYTHON", "GIT_"))}
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        os.chdir(source)
        os.execve(command[0], command, env)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("host", type=Path)
    operations = cli.add_mutually_exclusive_group(required=True)
    operations.add_argument("--stage", action="store_true")
    operations.add_argument("--automatic", action="store_true")
    operations.add_argument("--apply", action="store_true")
    args = cli.parse_args()
    os.umask(0o077)
    bootstrap = RuntimeBootstrap(args.host)
    if Path(__file__).resolve() == bootstrap.root/"bootstrap.py":
        body = owned(bootstrap.root/"bootstrap-install.json", private=True)
        checked = subprocess.run(["openssl","pkeyutl","-verify","-pubin","-inkey",owned(bootstrap.host/"approval.pub"),
            "-rawin","-in",body,"-sigfile",owned(bootstrap.root/"bootstrap-install.sig",private=True)],
            capture_output=True,timeout=10)
        require(checked.returncode == 0 and read(body,private=True)["bootstrap_sha256"] == checksum(__file__),
                "installed owner utility bootstrap differs from its approved source")
    if args.stage:
        source, selection = bootstrap.stage()
        print(json.dumps({"runtime_source": str(source), "source_commit": selection["source_commit"],
                          "selected_manifest_sha256": selection["selected"]["manifest_sha256"]}))
    else:
        bootstrap.execute("--automatic" if args.automatic else "--apply")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError, KeyError) as error:
        print("owner utility bootstrap: "+str(error), file=sys.stderr)
        sys.exit(1)
