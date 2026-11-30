"""Exercise the offline journal with real hub executables and a disposable service."""
from contextlib import closing
import json
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import uuid

from git_pin import HUB, PROJECT, hub
sys.path.insert(0, str(PROJECT / "src"))
from host_journal import durable_json, maintenance_lock
from host_launcher import Launcher, Systemd, checksum, manifest_checksum


class Interrupted(Exception):
    pass


class ProcessService:
    def __init__(self, root):
        self.root = root
        self.process = None

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(10)

    def start(self):
        if self.pid() == 0:
            self.process = subprocess.Popen(
                [sys.executable, "-B", PROJECT / "src/host_launcher.py", self.root, "serve"],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            )

    def pid(self):
        return self.process.pid if self.process and self.process.poll() is None else 0


class Interruptible:
    def __init__(self, service):
        self.service = service
        self.checkpoint = None

    def stop(self):
        self.service.stop()
        if self.checkpoint == "after-stop":
            raise Interrupted()

    def start(self):
        if self.checkpoint == "after-select":
            raise Interrupted()
        self.service.start()

    def pid(self):
        return self.service.pid()


def reject(callback, explanation):
    try:
        callback()
    except (ValueError, BlockingIOError) as error:
        assert explanation in str(error), error
    else:
        raise AssertionError("unexpected acceptance")


def fixture(root, service, unit):
    repository = root / "repository"
    repository.mkdir()
    old_state = root / "datasets" / "original"
    with hub(repository, old_state):
        pass
    with closing(sqlite3.connect(old_state / "coordination.sqlite")) as db:
        schema, = db.execute("PRAGMA user_version").fetchone()
    for name in ("artifacts", "releases"):
        (root / name).mkdir()
    with closing(socket.socket()) as handle:
        handle.bind(("127.0.0.1", 0))
        port = handle.getsockname()[1]
    host = {"host_id": "host-a", "hub_id": "stable-hub", "repository": str(repository),
            "port": port, "unit": unit}
    durable_json(root / "host.json", host)
    durable_json(old_state / "dataset.json", {"hub_id": "stable-hub", "dataset_id": "original"})
    (root / "service.token").write_text(secrets.token_hex(32))
    private = root / "signing.pem"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", private], check=True)
    subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", root / "approval.pub"], check=True)

    def release(name, previous):
        executable = root / "stage"
        shutil.copy2(HUB, executable)
        with executable.open("ab") as staged:
            staged.write(name.encode())  # Distinct ELF files that still run the real test hub.
        artifact = checksum(executable)
        executable.rename(root / "artifacts" / artifact)
        manifest = {"version": 1, "target": "linux-x86_64", "schema_version": schema,
                    "previous_release": previous, "artifact_sha256": artifact}
        digest = manifest_checksum(manifest)
        proof = {"state": "succeeded", "evidence": {"manifest_sha256": digest, "artifact_sha256": artifact}}
        return {"release_id": name, "manifest": manifest, "validations": [proof], "rehearsals": []}, digest

    initial, first = release("first", None)
    second, next_digest = release("second", "first")
    second["rehearsals"].append({"state": "succeeded", "evidence": {
        "manifest_sha256": next_digest, "previous_manifest_sha256": first,
        "recovery": {"strategy": "compatible-rollback"},
        "migration": {"from_schema": schema, "to_schema": schema}}})
    third, third_digest = release("third", "second")
    third["rehearsals"].append({"state": "succeeded", "evidence": {
        "manifest_sha256": third_digest, "previous_manifest_sha256": next_digest,
        "recovery": {"strategy": "restore-before-write-forward-after"},
        "migration": {"from_schema": schema, "to_schema": schema}}})
    for record, digest in ((initial, first), (second, next_digest), (third, third_digest)):
        durable_json(root / "releases" / (digest + ".json"), record)
    separate = root / "datasets" / "prepared"
    separate.mkdir()
    with closing(sqlite3.connect(old_state / "coordination.sqlite")) as old, closing(sqlite3.connect(separate / "coordination.sqlite")) as new:
        old.backup(new)
    separate_sha = checksum(separate / "coordination.sqlite")
    durable_json(separate / "dataset.json", {"hub_id": "stable-hub", "dataset_id": "prepared"})
    launcher = Launcher(root, service)

    def signed(ident, name, digest, generation, **overrides):
        request = root / (ident + ".json")
        signature = root / (ident + ".sig")
        evidence_sha = manifest_checksum(json.loads((root / "releases" / (digest + ".json")).read_text()))
        durable_json(request, {"version": 1, "transaction_id": ident, "hub_id": "stable-hub",
                               "host_id": "host-a", "action": "activate", "expected_generation": generation,
                               "release_id": name, "dataset_id": "original", "manifest_sha256": digest,
                               "release_evidence_sha256": evidence_sha, **overrides})
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", private,
                        "-in", request, "-out", signature], check=True)
        return request, signature

    boot = signed("boot", "first", first, 0)
    assert launcher.submit(*boot)["phase"] == "confirmed"
    original = service.pid()
    assert launcher.submit(*boot)["observed_pid"] == original
    reject(lambda: launcher.submit(*signed("stale", "second", next_digest, 0)), "stale")
    reject(lambda: launcher.submit(*signed("wrong-host", "second", next_digest, 1, host_id="host-b")), "different host")
    unsigned, signature = signed("altered", "second", next_digest, 1)
    unsigned.write_bytes(unsigned.read_bytes() + b" ")
    reject(lambda: launcher.submit(unsigned, signature), "signature")
    assert service.pid() == original
    assert launcher.journal()["pending"] is None

    service.checkpoint = "after-stop"
    try:
        launcher.submit(*signed("switch", "second", next_digest, 1))
        raise AssertionError("expected interruption")
    except Interrupted:
        pass
    assert service.pid() == 0
    assert launcher.journal()["selected"]["generation"] == 1
    assert launcher.journal()["transactions"]["switch"]["phase"] == "prepared"
    service.checkpoint = "after-select"
    try:
        Launcher(root, service).recover()
        raise AssertionError("expected interruption")
    except Interrupted:
        pass
    assert service.pid() == 0
    assert launcher.journal()["selected"]["generation"] == 2
    assert launcher.journal()["transactions"]["switch"]["phase"] == "selected"
    service.checkpoint = None
    if "--systemd" in sys.argv[2:]:
        output = subprocess.check_output([PROJECT / "host" / "ascin-recover", root], text=True)
        assert json.loads(output)["pending"] is None
    else:
        assert Launcher(root, service).recover()["pending"] is None
    assert launcher.journal()["selected"]["release_id"] == "second"

    separate_approval = signed("separate", "third", third_digest, 2, dataset_id="prepared",
                              dataset_sha256=separate_sha)
    assert launcher.submit(*separate_approval)["phase"] == "confirmed"
    assert launcher.journal()["selected"]["dataset_id"] == "prepared"
    assert (root / "artifacts" / initial["manifest"]["artifact_sha256"]).is_file()

    service.stop()
    durable_json(root / "host.json", {**host, "host_id": "host-b"})
    replacement = Launcher(root, service)
    options = {"host_id": "host-b", "action": "takeover", "dataset_id": "prepared"}
    reject(lambda: replacement.submit(*signed("no-fence", "third", third_digest, 3, **options)), "fencing")
    takeover = signed("takeover", "third", third_digest, 3, **options,
                      fenced_host="host-a", fence_evidence="disposable-process-stop")
    with maintenance_lock(separate / "hub.lock"):
        reject(lambda: replacement.submit(*takeover), "temporarily unavailable")
        assert service.pid() == 0
    recovered = Launcher(root, service).recover()
    assert recovered["selected"]["host_id"] == "host-b"
    assert recovered["selected"]["generation"] == 4
    assert recovered["selected"]["dataset_id"] == "prepared"
    assert recovered["pending"] is None
    assert replacement.submit(*takeover)["observed_pid"] == service.pid()
    print("Verified generations 1–4, both journal interruptions, and signed takeover", flush=True)


def main():
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="host-fixture-", dir=scratch) as directory:
        root = Path(directory)
        use_systemd = "--systemd" in sys.argv[2:]
        unit = "ascin-disposable-" + uuid.uuid4().hex + ".service"
        if use_systemd:
            unit = subprocess.check_output(["systemd-escape", "--path",
                "--template=ascin-hub@.service", str(root)], text=True).strip()
            service = Systemd(unit)
            package = root / "launcher"
            package.mkdir()
            for module in ("host_launcher.py", "host_journal.py"):
                shutil.copy2(PROJECT / "src" / module, package / module)
            bootstrap = root / "bootstrap"
            bootstrap.mkdir()
            for relative in ("host/launcher_bootstrap.py", "src/host_journal.py", "src/launcher_bundle.py"):
                shutil.copy2(PROJECT / relative, bootstrap)
            path = root / unit
            shutil.copy2(PROJECT / "host" / "ascin-hub@.service", path)
            subprocess.run(["systemctl", "--user", "link", "--runtime", str(path)], check=True)
        else:
            service = ProcessService(root)
        try:
            fixture(root, Interruptible(service), unit)
        finally:
            service.stop()
            if use_systemd:
                subprocess.run(["systemctl", "--user", "disable", "--runtime", unit], check=True)


if __name__ == "__main__":
    main()
