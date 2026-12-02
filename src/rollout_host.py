"""Drive a signed rollout in a systemd unit independent of the serving hub."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

from host_journal import durable_json, maintenance_lock, read_json
from host_launcher import Launcher, checksum, identifier, require, sync_path
from migration_snapshot import backup_database, snapshot_inventory, verify_continuity, verification_patch


class Rollout(Launcher):
    def prepare(self, ident, release, state):
        ident = identifier(ident)
        approval, fingerprint = self.approval(self.root / "approvals" / f"{ident}.json",
                                              self.root / "approvals" / f"{ident}.sig")
        require(approval["transaction_id"] == ident and approval["release_id"] == release,
                "approval does not match the invocation and release")
        require(approval["action"] in ("activate", "rollback"), "not a coordinator rollout")
        limit = approval.get("drain_seconds")
        require(type(limit) is int and 1 <= limit <= 300, "approval requires a drain deadline of 1–300 seconds")
        require("dataset_sha256" not in approval, "managed cutover prepares its dataset after draining")
        with maintenance_lock(self.root / "maintenance.lock"):
            record = self.journal()
            existing = record["transactions"].get(ident)
            if existing is not None:
                require(existing.get("managed") and existing["approval_sha256"] == fingerprint,
                        "transaction ID already used")
                return existing
            previous = record["selected"]
            require(previous and previous["host_id"] == self.host_id
                    and state.resolve() == self.state_path(previous), "invocation is from an unselected dataset")
            require(record["pending"] is None, "finish the pending host transaction")
            target = self.preflight(approval, previous, managed=True, journal=record)
            if target["dataset_id"] != previous["dataset_id"]:
                require(not self.state_path(target).exists(), "new dataset ID is already in use")
            tx = {"managed": True, "phase": "prepared", "approval": approval, "approval_sha256": fingerprint,
                  "signer_sha256": checksum(self.root / "approval.pub"), "previous": previous, "target": target,
                  "launcher_digest": self.pin_launcher()}
            record["pending"] = ident
            record["transactions"][ident] = tx
            durable_json(self.path, record)
            return tx

    def schedule(self, ident):
        ident = identifier(ident)
        suffix = hashlib.sha256(f"{self.root}:{ident}".encode()).hexdigest()[:20]
        unit = f"ascin-rollout-{suffix}.service"
        invocation = ["systemd-run", "--user", "--collect", "--quiet", f"--unit={unit}"]
        if self.launcher_digest() is not None:
            invocation.append(f"--setenv=ASCIN_LAUNCHER_DIGEST={self.launcher_digest()}")
        invocation.extend(["/usr/bin/python3", "-B", Path(__file__).resolve(), self.root, "drive", ident])
        result = subprocess.run(invocation, capture_output=True, text=True, timeout=15)
        if result.returncode:
            status = subprocess.run(["systemctl", "--user", "is-active", "--quiet", unit], timeout=5)
            require(status.returncode == 0, result.stderr.strip())

    def state_path(self, selected):
        return self.root / "datasets" / identifier(selected["dataset_id"])

    def drain(self, ident, tx):
        database = self.state_path(tx["previous"]) / "coordination.sqlite"
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
            while True:
                fence = db.execute("SELECT active,closed_unix_ms FROM rollout_gate WHERE invocation=?", [ident]).fetchone()
                if fence is None:
                    # A crash before coordination closed the gate can safely restart the old selection.
                    self.service.start()
                    raise RuntimeError("waiting for coordination to record the drain gate")
                active_at_cutoff, closed = fence
                interrupted, running = db.execute(
                    """SELECT EXISTS(SELECT 1 FROM calls
                         WHERE id IN (SELECT value FROM json_each(?)) AND state='interrupted'),
                       EXISTS(SELECT 1 FROM calls WHERE state='running')""",
                    [active_at_cutoff],
                ).fetchone()
                if interrupted:
                    return "a claimed invocation was interrupted before drain completed"
                if not running:
                    return None
                if time.time_ns() // 1000000 >= closed + tx["approval"]["drain_seconds"] * 1000:
                    return "drain deadline expired with active invocations"
                time.sleep(.1)

    def prepare_dataset(self, tx, binary):
        target, previous = tx["target"], tx["previous"]
        directory = self.state_path(target)
        if directory == self.state_path(previous):
            return self.dataset(target)
        ident = tx["approval"]["transaction_id"]
        # A renamed directory is a durable checkpoint. Retry only accepts a directory from this transaction.
        marker = directory / "rollout.json"
        if directory.exists():
            require(read_json(marker)["transaction_id"] == ident, "new dataset belongs to another transaction")
            tx["migration"] = read_json(marker)["migration"]
            return self.dataset(target)
        source = self.state_path(previous)
        with tempfile.TemporaryDirectory(prefix=f".{ident}-", dir=directory.parent) as work:
            stage = Path(work) / "dataset"
            stage.mkdir()
            database = stage / "rehearsal.sqlite"
            backup_database(source / "coordination.sqlite", database)
            before = snapshot_inventory(database)
            migration = json.loads(subprocess.check_output(
                [binary, "rehearsal-store", database], text=True, timeout=45,
            ))
            require(migration["from_schema"] == previous["schema_version"]
                    and migration["to_schema"] == target["schema_version"], "migration disagrees with signed release")
            manifest = self.release(tx["approval"])["manifest"]
            declared = manifest["migrations"]
            require(not declared or migration["applied_migrations"] == declared, "migration IDs differ from approved release")
            patch = verification_patch(manifest, previous, previous["generation"])
            verify_continuity(before, snapshot_inventory(database), patch)
            with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
                require(db.execute("SELECT invocation FROM rollout_gate").fetchone() == (ident,),
                        "migration must preserve the rollout gate")
            backup_database(database, stage / "coordination.sqlite")
            for child in ("artifacts", "logs"):
                if (source / child).is_dir():
                    shutil.copytree(source / child, stage / child)
                    for path in (stage / child).iterdir():
                        if path.is_file():
                            sync_path(path)
                    sync_path(stage / child, os.O_RDONLY | os.O_DIRECTORY)
            for sha in before["artifact_sha256s"]:
                require(len(sha) == 64 and set(sha) <= set("0123456789abcdef"), "invalid artifact digest in dataset")
                artifact = stage / "artifacts" / sha
                require(checksum(artifact) == sha, "migration must preserve referenced artifact " + sha)
            for sha in before["transfer_sha256s"]:
                require(len(sha)==64 and set(sha)<=set("0123456789abcdef") and
                        checksum(stage/"artifacts"/("import-"+sha))==sha,"imported artifact digest differs")
            database.unlink()
            for sidecar in stage.glob("rehearsal.sqlite-*"):
                sidecar.unlink()
            sync_path(stage / "coordination.sqlite")
            durable_json(stage / "dataset.json", {"hub_id": self.hub_id, "dataset_id": target["dataset_id"]})
            durable_json(stage / "rollout.json", {"transaction_id": ident, "migration": migration})
            stage.rename(directory)
            sync_path(directory.parent, os.O_RDONLY | os.O_DIRECTORY)
        tx["migration"] = migration
        return self.dataset(target)

    def drive(self, ident=None):
        with maintenance_lock(self.root / "maintenance.lock"):
            record = self.journal()
            pending = record["pending"]
            if pending is None:
                return record
            require(ident is None or pending == ident, "a different transaction owns the host")
            tx = record["transactions"][pending]
            self.check_launcher(tx)
            if not tx.get("managed"):
                self.finish(record)
                return record
            require(tx["target"]["host_id"] == self.host_id, "pending transaction belongs to another host")
            if tx["phase"] == "prepared":
                issue = self.drain(pending, tx)
                if issue is not None:
                    tx["phase"], tx["detail"] = "aborted", issue
                    record["pending"] = None
                    durable_json(self.path, record)
                    return record
                tx["phase"] = "drained"
                tx["interruption_started"] = time.time_ns()
                durable_json(self.path, record)
            target = tx["target"]
            binary = self.binary(target)
            if tx["phase"] == "drained":
                self.service.stop()
                original = self.state_path(tx["previous"])
                with maintenance_lock(original / "hub.lock"):
                    directory = self.prepare_dataset(tx, binary)
                    if directory != original:
                        with maintenance_lock(directory / "hub.lock"):
                            self.commit(record, tx, binary, directory)
                    else:
                        self.commit(record, tx, binary, directory)
            require(tx["phase"] == "selected" and record["selected"] == target, "inconsistent rollout journal")
            try:
                self.service.start()
                tx["observed_pid"] = self.readiness(target)
                with tempfile.TemporaryDirectory(prefix="cutover-probe-", dir=self.root) as cwd:
                    env = {key: os.environ[key] for key in ("PATH",) if key in os.environ}
                    env.update(GIT_CONFIG_GLOBAL="/dev/null", GIT_CONFIG_NOSYSTEM="1")
                    tx["probe"] = json.loads(subprocess.check_output(
                        ["/usr/bin/python3", "-B", Path(__file__).resolve().with_name("release_check.py"),
                         binary, str(target["schema_version"])], cwd=cwd, env=env, text=True, timeout=40,
                    ))
            except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError):
                self.service.stop()
                raise
            tx["interruption_ms"] = max(0, (time.time_ns() - tx["interruption_started"]) // 1000000)
            tx["phase"] = "confirmed"
            record["pending"] = None
            durable_json(self.path, record)
            return record


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    verbs = cli.add_subparsers(dest="command", required=True)
    prepare = verbs.add_parser("prepare")
    prepare.add_argument("invocation")
    prepare.add_argument("release")
    prepare.add_argument("state", type=Path)
    for command in ("schedule", "drive"):
        verb = verbs.add_parser(command)
        verb.add_argument("invocation", nargs=None if command == "schedule" else "?")
    args = cli.parse_args()
    os.umask(0o077)
    launcher = Rollout(args.root)
    if args.command == "prepare":
        launcher.prepare(args.invocation, args.release, args.state)
    elif args.command == "schedule":
        launcher.schedule(args.invocation)
    else:
        print(json.dumps(launcher.drive(args.invocation), indent=2))


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as error:
        print(f"ascin rollout: {error}", file=sys.stderr)
        sys.exit(1)
