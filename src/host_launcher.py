"""Perform one authorized Linux host transaction without the coordinator."""
import argparse
from contextlib import ExitStack, closing
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import time

from host_journal import durable_json, maintenance_lock, read_json


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identifier(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,63}", value),
            "invalid host object ID")
    return value


def digest_id(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value), "invalid SHA-256")
    return value


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def manifest_checksum(value):
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def sync_path(path, flags=os.O_RDONLY):
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Systemd:
    def __init__(self, unit):
        require(len(unit) <= 255 and re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9_.@-]|\\x[0-9a-f]{2})*\.service", unit),
                "invalid service unit")
        self.unit = unit

    def command(self, action, *options):
        return subprocess.check_output(
            ["systemctl", "--user", "--no-ask-password", action, self.unit, *options],
            text=True, timeout=30,
        ).strip()

    def stop(self):
        self.command("stop")
        require(self.command("show", "--property=MainPID", "--value") == "0",
                "the previous service still has a main process")

    def start(self):
        self.command("start")

    def pid(self):
        return int(self.command("show", "--property=MainPID", "--value"))


class Launcher:
    def __init__(self, root, service=None):
        self.root = root.resolve(strict=True)
        self.path = self.root / "journal.json"
        self.config = read_json(self.root / "host.json")
        self.host_id = identifier(self.config["host_id"])
        self.hub_id = identifier(self.config["hub_id"])
        self.repository = Path(self.config["repository"]).resolve(strict=True)
        self.port = self.config["port"]
        require(type(self.port) is int and 0 < self.port <= 65535, "invalid service port")
        self.service = service if service is not None else Systemd(self.config["unit"])

    def journal(self):
        if not self.path.exists():
            return {"version": 1, "hub_id": self.hub_id, "selected": None,
                    "pending": None, "transactions": {}}
        record = read_json(self.path)
        require(record["version"] == 1 and record["hub_id"] == self.hub_id,
                "journal belongs to a different hub or protocol")
        return record

    def approval(self, request, signature):
        data, signed = request.read_bytes(), signature.read_bytes()
        require(len(data) <= 16384 and len(signed) == 64, "invalid approval envelope size")
        with tempfile.TemporaryDirectory(prefix="approval-", dir=self.root) as folder:
            body, sig = Path(folder) / "body", Path(folder) / "sig"
            body.write_bytes(data)
            sig.write_bytes(signed)
            result = subprocess.run(
                ["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", self.root / "approval.pub",
                 "-rawin", "-in", body, "-sigfile", sig],
                capture_output=True, timeout=5,
            )
        require(result.returncode == 0, "approval signature is invalid")
        document = json.loads(data)
        fields = {"version", "transaction_id", "action", "host_id", "hub_id", "expected_generation",
                  "release_id", "manifest_sha256", "release_evidence_sha256", "dataset_id"}
        optional = {"dataset_sha256", "fenced_host", "fence_evidence", "drain_seconds", "required_launcher_sha256"}
        require(isinstance(document, dict) and fields <= document.keys() <= fields | optional,
                "invalid approval fields")
        require(document["version"] == 1 and document["action"] in ("activate", "takeover", "rollback"),
                "unsupported approval")
        require(document["host_id"] == self.host_id and document["hub_id"] == self.hub_id,
                "approval is for a different host or hub")
        require(type(document["expected_generation"]) is int and document["expected_generation"] >= 0,
                "invalid expected generation")
        for field in ("transaction_id", "release_id", "dataset_id"):
            identifier(document[field])
        digest_id(document["manifest_sha256"])
        digest_id(document["release_evidence_sha256"])
        return document, hashlib.sha256(data).hexdigest()

    def release(self, approval):
        digest = approval["manifest_sha256"]
        evidence = self.root / "releases" / (approval["release_evidence_sha256"] + ".json")
        record = read_json(evidence if evidence.exists() else self.root / "releases" / (digest + ".json"))
        require(manifest_checksum(record) == approval["release_evidence_sha256"],
                "staged release evidence differs from approval")
        manifest = record["manifest"]
        require(record["release_id"] == approval["release_id"] and manifest_checksum(manifest) == digest
                and manifest["target"] == "linux-x86_64" and manifest["version"] == 1,
                "staged manifest differs from approval")
        artifact = digest_id(manifest["artifact_sha256"])
        require(any(row["state"] == "succeeded"
                    and row["evidence"]["manifest_sha256"] == digest
                    and row["evidence"]["artifact_sha256"] == artifact
                    for row in record["validations"]), "release has no matching smoke receipt")
        return record

    def dataset(self, selected, staged_digest=None):
        directory = self.root / "datasets" / identifier(selected["dataset_id"])
        require(read_json(directory / "dataset.json") == {
            "hub_id": self.hub_id, "dataset_id": selected["dataset_id"]}, "dataset identity differs")
        path = directory / "coordination.sqlite"
        if staged_digest:
            wal = directory / "coordination.sqlite-wal"
            require(not wal.exists() or wal.stat().st_size == 0, "staged dataset has a live WAL")
            require(checksum(path) == digest_id(staged_digest), "staged database differs from approval")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            schema, = db.execute("PRAGMA user_version").fetchone()
            repository, = db.execute("SELECT path FROM workspace").fetchone()
        require(schema == selected["schema_version"] and Path(repository) == self.repository,
                "dataset schema or repository differs from the selected release")
        return directory

    def binary(self, selected):
        digest = digest_id(selected["artifact_sha256"])
        path = self.root / "artifacts" / digest
        require(path.is_file() and os.access(path, os.X_OK) and checksum(path) == digest,
                "selected executable is missing or differs from its digest")
        return path

    def launcher_digest(self):
        digest = os.environ.get("ASCIN_LAUNCHER_DIGEST")
        return digest_id(digest) if digest is not None else None

    def pin_launcher(self):
        digest = self.launcher_digest()
        selection = self.root / "launcher-selection.json"
        if selection.exists():
            require(digest == read_json(selection)["default"], "selected launcher changed before host transaction")
        else:
            require(digest is None, "launcher is not enrolled for this host")
        return digest

    def check_launcher(self, tx):
        require(tx.get("launcher_digest") == self.launcher_digest(), "host transaction pins a different launcher")

    def preflight(self, approval, selected, *, managed=False, journal=None):
        requested = approval.get("required_launcher_sha256")
        if requested is not None:
            require(digest_id(requested) == self.launcher_digest(), "confirm the required launcher release first")
        record = self.release(approval)
        manifest = record["manifest"]
        target = {
            "host_id": self.host_id, "generation": approval["expected_generation"] + 1,
            "release_id": approval["release_id"], "manifest_sha256": approval["manifest_sha256"],
            "release_evidence_sha256": approval["release_evidence_sha256"],
            "dataset_id": approval["dataset_id"], "schema_version": manifest["schema_version"],
            "artifact_sha256": manifest["artifact_sha256"],
        }
        staged = approval.get("dataset_sha256")
        if selected is None:
            require(approval["action"] == "activate" and approval["expected_generation"] == 0,
                    "first selection requires generation zero")
        else:
            require(approval["expected_generation"] == selected["generation"], "stale expected generation")
            same_dataset = target["dataset_id"] == selected["dataset_id"]
            if approval["action"] == "takeover":
                require(same_dataset and all(target[key] == selected[key] for key in
                    ("release_id", "manifest_sha256", "schema_version", "artifact_sha256")),
                    "takeover must keep the confirmed executable and dataset")
                if selected["host_id"] != self.host_id:
                    require(approval.get("fenced_host") == selected["host_id"]
                            and isinstance(approval.get("fence_evidence"), str)
                            and approval["fence_evidence"].strip(),
                            "takeover requires signed evidence of fencing the former host")
            elif approval["action"] == "rollback":
                require(managed and same_dataset and target["schema_version"] == selected["schema_version"],
                        "rollback requires a compatible, shared dataset")
                last = next((tx["previous"] for tx in journal["transactions"].values()
                             if tx["phase"] == "confirmed" and tx["target"] == selected), None)
                require(last and all(last[key] == target[key] for key in
                    ("release_id", "manifest_sha256", "dataset_id", "artifact_sha256", "schema_version")),
                    "rollback must select the previous confirmed executable on the current dataset")
            else:
                require(selected["host_id"] == self.host_id, "adopt the surviving hub before upgrading")
                require(manifest["previous_release"] == selected["release_id"],
                        "release has a different previous release")
                strategy = "compatible-rollback" if same_dataset else "restore-before-write-forward-after"
                patch = manifest.get("migration_patch")
                patch_digest = manifest_checksum(patch) if patch is not None else None
                if patch is not None:
                    require(patch.get("base", {}).get("generation") == selected["generation"],
                            "migration patch has a stale production generation")
                require(any(row["state"] == "succeeded"
                            and row["evidence"]["manifest_sha256"] == target["manifest_sha256"]
                            and row["evidence"]["previous_manifest_sha256"] == selected["manifest_sha256"]
                            and row["evidence"].get("migration_patch_sha256") == patch_digest
                            and row["evidence"]["recovery"]["strategy"] == strategy
                            and row["evidence"]["migration"]["from_schema"] == selected["schema_version"]
                            and row["evidence"]["migration"]["to_schema"] == target["schema_version"]
                            for row in record["rehearsals"]), "release has no matching migration rehearsal")
                if same_dataset:
                    require(target["schema_version"] == selected["schema_version"] and not staged,
                            "a shared dataset must already match the selected schema")
                elif not managed:
                    require(staged is not None, "selection of a new dataset requires its signed digest")
        self.binary(target)
        if not managed or selected is None or target["dataset_id"] == selected["dataset_id"]:
            self.dataset(target, staged)
        return target

    def readiness(self, selected):
        token = self.token()
        binary = self.binary(selected)
        until = time.monotonic() + 8
        while time.monotonic() < until:
            pid = self.service.pid()
            try:
                if pid > 0 and binary.samefile(Path("/proc") / str(pid) / "exe"):
                    with closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=1)) as client:
                        client.request("GET", "/registry", headers={"Authorization": "Bearer " + token})
                        if client.getresponse().status == 200 and self.service.pid() == pid:
                            self.dataset(selected)
                            return pid
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(.1)
        raise RuntimeError("selected service did not pass readiness")

    def token(self):
        token = (self.root / "service.token").read_text(encoding="ascii").strip()
        require(bool(re.fullmatch(r"[A-Za-z0-9_-]+", token)), "invalid service credential")
        return token

    def submit(self, request, signature):
        approval, fingerprint = self.approval(request, signature)
        require("drain_seconds" not in approval and approval["action"] != "rollback",
                "use coordination to submit a managed rollout")
        ident = approval["transaction_id"]
        with maintenance_lock(self.root / "maintenance.lock"):
            record = self.journal()
            transaction = record["transactions"].get(ident)
            if transaction is not None:
                require(transaction["approval_sha256"] == fingerprint, "transaction ID already used")
            else:
                require(record["pending"] is None, "finish the pending transaction first")
                previous = record["selected"]
                target = self.preflight(approval, previous)
                transaction = {"phase": "prepared", "approval": approval, "approval_sha256": fingerprint,
                               "previous": previous, "target": target, "launcher_digest": self.pin_launcher()}
                record["pending"] = ident
                record["transactions"][ident] = transaction
                durable_json(self.path, record)
            if record["pending"] == ident:
                self.finish(record)
            return transaction

    def finish(self, record):
        ident = record["pending"]
        tx = record["transactions"][ident]
        self.check_launcher(tx)
        target, previous = tx["target"], tx["previous"]
        require(target["host_id"] == self.host_id, "pending transaction belongs to another host")
        if tx["phase"] == "prepared":
            require(self.preflight(tx["approval"], previous) == target, "staged selection changed")
            self.token()
            self.service.stop()
            names = {target["dataset_id"]}
            if previous is not None:
                names.add(previous["dataset_id"])
            with ExitStack() as locks:
                for name in sorted(names):
                    directory = self.root / "datasets" / name
                    locks.enter_context(maintenance_lock(directory / "hub.lock"))
                dataset = self.dataset(target, tx["approval"].get("dataset_sha256"))
                binary = self.binary(target)
                self.commit(record, tx, binary, dataset)
        require(tx["phase"] == "selected" and record["selected"] == target, "inconsistent host journal")
        try:
            self.service.start()
            tx["observed_pid"] = self.readiness(target)
        except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError):
            self.service.stop()
            raise
        tx["phase"] = "confirmed"
        record["pending"] = None
        durable_json(self.path, record)

    def commit(self, record, tx, binary, dataset):
        for path in (binary, dataset / "coordination.sqlite", dataset / "dataset.json"):
            sync_path(path)
        wal = dataset / "coordination.sqlite-wal"
        if wal.is_file():
            sync_path(wal)
        for path in (binary.parent, dataset, dataset.parent):
            sync_path(path, os.O_RDONLY | os.O_DIRECTORY)
        record["selected"] = tx["target"]
        tx["phase"] = "selected"
        durable_json(self.path, record)

    def recover(self):
        with maintenance_lock(self.root / "maintenance.lock"):
            record = self.journal()
            if record["pending"] is not None:
                require(not record["transactions"][record["pending"]].get("managed"),
                        "use the coordinated rollout recovery entry point")
                self.finish(record)
            return record

    def serve(self):
        record = self.journal()
        selected = record["selected"]
        require(selected and selected["host_id"] == self.host_id, "this host has no selected hub")
        if record["pending"] is not None:
            pending = record["transactions"][record["pending"]]
            self.check_launcher(pending)
            require((pending["phase"] == "selected" and pending["target"] == selected)
                    or (pending.get("managed") and pending["phase"] == "prepared" and pending["previous"] == selected),
                    "a pending transaction requires recovery before startup")
        binary = self.binary(selected)
        dataset = self.dataset(selected)
        env = dict(os.environ, ASCIN_TOKEN=self.token(), ASCIN_PORT=str(self.port), ASCIN_HOST_ROOT=str(self.root))
        releases = self.root / "releases"
        evidence = releases / (selected.get("release_evidence_sha256", selected["manifest_sha256"]) + ".json")
        manifest = read_json(evidence if evidence.exists() else releases / (selected["manifest_sha256"] + ".json"))["manifest"]
        require(manifest_checksum(manifest) == selected["manifest_sha256"], "serving source manifest differs")
        source = manifest.get("source", {})
        env.pop("ASCIN_SERVING_SOURCE", None)
        env.pop("ASCIN_SERVING_REPOSITORY", None)
        if source.get("repository") == str(self.repository) and source.get("commit"):
            env.update(ASCIN_SERVING_SOURCE=source["commit"], ASCIN_SERVING_REPOSITORY=str(self.repository))
        os.execve(binary, [binary, self.repository, dataset], env)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    verbs = cli.add_subparsers(dest="command", required=True)
    for command in ("serve", "status", "recover"):
        verbs.add_parser(command)
    submit = verbs.add_parser("submit")
    submit.add_argument("request", type=Path)
    submit.add_argument("signature", type=Path)
    args = cli.parse_args()
    os.umask(0o077)
    launcher = Launcher(args.root)
    if args.command == "serve":
        launcher.serve()
    elif args.command == "status":
        print(json.dumps(launcher.journal(), indent=2))
    elif args.command == "recover":
        print(json.dumps(launcher.recover(), indent=2))
    else:
        print(json.dumps(launcher.submit(args.request, args.signature), indent=2))


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as error:
        print(f"ascin host: {error}", file=sys.stderr)
        sys.exit(1)
