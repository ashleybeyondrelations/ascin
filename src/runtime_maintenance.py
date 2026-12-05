"""Signed, restart-safe installation of compact Core and Flow databases.

The user service may run automatic lifecycle maintenance only at an idle boundary.
An explicit --apply runs the same fenced path. Source databases are renamed for
rollback until authenticated health succeeds, then obsolete copies are released.
"""
import argparse
from contextlib import closing, ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
from urllib.request import Request, urlopen

from host_journal import durable_json, maintenance_lock, read_json
import runtime_data as data
from storage_cleanup import policy as storage_policy


def service(action, name):
    return subprocess.run(["systemctl", "--user", action, name], capture_output=True,
                          text=True, timeout=45, check=action != "is-active").returncode == 0


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def connect(path):
    return closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True))


def idle(core):
    with connect(core) as db:
        return not db.execute("""SELECT 1 FROM calls WHERE state NOT IN
            ('succeeded','failed','cancelled','expired') LIMIT 1""").fetchone()


@contextmanager
def fence_admission(core):
    # A queued call cannot become running after the idle observation. Holding
    # SQLite's writer lock spans that observation and the actual service stop.
    # The transaction changes no rows and is released once process locks are held.
    with closing(sqlite3.connect(core, timeout=1)) as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            if db.execute("""SELECT 1 FROM calls WHERE state NOT IN
                    ('succeeded','failed','cancelled','expired') LIMIT 1""").fetchone():
                raise ValueError("work became unsettled before the maintenance fence")
            yield
        finally:
            db.rollback()


def release_resources(core, flow, state, settings, preview=False, backups=(), backup_roots=()):
    """Release exact owned paths and orphans under a fresh consumer barrier."""
    from data_lifecycle import analyze
    from storage_cleanup import cleanup, discover_resources, bounded_rollback, discover_host_datasets
    state = Path(state).resolve()
    host = state.parent.parent
    held = set()

    def discover():
        protected = {"version": 1, "consumers": []}
        manifest = state / "storage-consumers.json"
        if manifest.exists():
            protected = read_json(manifest)
            data.require(protected.get("version") == 1 and isinstance(protected.get("consumers"), list),
                         "invalid storage consumer manifest")
        journal_path = host / "journal.json"
        obsolete = {"candidates": [], "roots": [], "holds": []}
        if journal_path.exists() and state.parent.name == "datasets":
            journal = read_json(journal_path)
            obsolete = discover_host_datasets(host, journal, settings, journal_mtime=journal_path.stat().st_mtime, owned_locks=held, protected=protected)
            for selection in bounded_rollback(journal, settings,
                                              journal_mtime=journal_path.stat().st_mtime):
                digest = selection.get("artifact_sha256")
                if digest:
                    protected["consumers"].append({"consumer": "installation:" + str(selection.get("generation")),
                        "reason": "current, pending or bounded rollback release",
                        "release_event": "host selection or rollback window expires",
                        "artifact_sha256s": [digest]})
        with data.readonly(core) as db:
            with data.readonly(flow) if flow else closing(sqlite3.connect(":memory:")) as flow_db:
                analysis = analyze(db, flow_db)
                # Reviewed source/package holds survive while redundant worker
                # scratch can leave at an individual test checkpoint.
                for row in analysis["jobs"]:
                    row["holds"] = [hold for hold in row["holds"] if hold["reason"] in (
                        "invocation is unsettled", "provider turn needs reconciliation", "continuation is pending")]
                found = discover_resources(db, state, analysis, protected=protected, backups=backups)
                found["candidates"].extend(obsolete["candidates"])
                found["roots"].extend(obsolete["roots"])
                found["holds"] = obsolete["holds"]
                return found

    discovered = discover()
    if not discovered["candidates"] or not discovered["roots"]:
        return {"resources": [], "files": 0, "logical_bytes": 0, "returned_bytes": 0, "holds": discovered.get("holds", [])}

    from contextlib import ExitStack
    with ExitStack() as locks:
        def recheck(candidate):
            if not any(row["path"] == candidate["path"] and row["consumer"] == candidate["consumer"]
                       for row in discover()["candidates"]):
                return False
            if candidate.get("dataset_root") and candidate["dataset_root"] not in held:
                locks.enter_context(maintenance_lock(Path(candidate["dataset_root"]) / "hub.lock"))
                held.add(candidate["dataset_root"])
            return True
        result = cleanup(discovered["candidates"], discovered["protected"], settings,
                   roots=discovered["roots"], preview=preview, fenced=not preview, recheck=recheck,
                   backups=backups, backup_roots=backup_roots)
        result["holds"].extend(discovered.get("holds", []))
        return result


def health(host, selected):
    config = read_json(host / "host.json")
    token = (host / "service.token").read_text().strip()
    # Launcher host labels identify the installation, not Core's durable API
    # identity. Bind health to the exact selected database being validated.
    with connect(host / "datasets" / selected["dataset_id"] / "coordination.sqlite") as db:
        identities = db.execute("SELECT id FROM hub_identity").fetchall()
    data.require(len(identities) == 1, "selected dataset has no unique Core identity")
    expected_hub = identities[0][0]
    deadline = time.monotonic() + 25
    while True:
        try:
            request = Request(f'http://127.0.0.1:{config["port"]}/hub',
                              headers={"Authorization": "Bearer " + token})
            with urlopen(request, timeout=3) as response:
                result = json.load(response)
            data.require(result["hub"] == expected_hub and
                         result["generation"] == selected["generation"] and
                         result["release"] == selected["release_id"], "compact runtime identity differs")
            intent = read_json(host / "data-maintenance.json")
            validation = intent["phase"] == "installed"
            data.require(result.get("validation_only") is validation,
                         "Core did not confirm the required read-only validation fence")
            # These authorized reads exercise configuration/role lookup while
            # the validation instance has no schedulers or writable connection.
            for route in ("/tools", "/registry", "/grants"):
                time.sleep(1)
                check = Request(f'http://127.0.0.1:{config["port"]}' + route,
                                headers={"Authorization": "Bearer " + token})
                with urlopen(check, timeout=3) as response:
                    json.load(response)
            return result
        except (OSError, ValueError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def restore(intent):
    # Missing backup means the corresponding rename had not happened yet.
    for entry in reversed(intent["files"]):
        source, backup = Path(entry["path"]), Path(entry["backup"])
        if backup.exists():
            for suffix in ("-wal", "-shm"):
                Path(str(source) + suffix).unlink(missing_ok=True)
            os.replace(backup, source)
            sync_directory(source.parent)


def lock_sources(core, flow):
    """Verify stopped writers even when a caller omitted or misnamed a unit."""
    core_locks, flow_locks = ExitStack(), ExitStack()
    try:
        core_locks.enter_context(maintenance_lock(Path(core).parent / "hub.lock"))
        if flow:
            flow_locks.enter_context(maintenance_lock(Path(str(flow) + ".lock")))
        return core_locks, flow_locks
    except BaseException:
        core_locks.close()
        flow_locks.close()
        raise


def recover(host, control=service, owners=None):
    path = host / "data-maintenance.json"
    if not path.exists():
        return
    intent = read_json(path)
    if intent["phase"] in ("complete", "restored"):
        return
    for unit in intent["units"]:
        control("stop", unit)
    with ExitStack() as locks:
        for entry in intent["files"]:
            original = Path(entry["path"])
            lock = Path(str(original) + ".lock") if original.name == "flow.sqlite" else original.parent / "hub.lock"
            locks.enter_context(maintenance_lock(lock))
        if intent["phase"] != "verified":
            restore(intent)
            intent["phase"] = "restored"
        else:
            if intent.get("owner_plan"):
                data.require(owners is not None, "Flow dataset owners are required to finish committed retirement")
                intent["owner_cleanup"] = owners.apply(intent["owner_plan"])
            for entry in intent["files"]:
                Path(entry["backup"]).unlink(missing_ok=True)
            intent["phase"] = "complete"
        durable_json(path, intent)
    for unit in reversed(intent["running"]):
        control("start", unit)


def maintain(host, source, writers=(), mode="lifecycle", automatic=False, control=service,
             check_health=health, backup_root=None, owners=None):
    host, source = Path(host).resolve(), Path(source).resolve()
    config = read_json(host / "host.json")
    units = list(dict.fromkeys([*writers, config["unit"]]))
    data.require(all(unit.endswith(".service") and not unit.startswith("-") for unit in units), "invalid writer unit")
    with maintenance_lock(host / "maintenance.lock"):
        recover(host, control, owners)
        journal = read_json(host / "journal.json")
        data.require(journal["pending"] is None, "finish the pending host transaction first")
        selected = journal["selected"]
        if selected.get("release_evidence_sha256"):
            evidence = read_json(host / "releases" / (selected["release_evidence_sha256"] + ".json"))
            reference = data.source_reference(source)
            data.require(evidence["manifest_sha256"] == selected["manifest_sha256"] and
                         evidence["manifest"]["source"]["commit"] == reference["revision"] and not reference["dirty"],
                         "retirement runtime must match the selected clean source release")
        core = host / "datasets" / selected["dataset_id"] / "coordination.sqlite"
        flow = host / "flow" / "flow.sqlite"
        flow = flow if flow.exists() else None
        settings_path = host / "runtime-settings.json"
        settings = read_json(settings_path).get("storage", {}) if settings_path.exists() else {}
        archive_root = data.backup_root_for(core, source, backup_root)
        backup_roots = [archive_root]
        owner_pending = owners is not None and owners.pending()
        if automatic and (not settings.get("cleanup_enabled", True) or not idle(core)):
            return {"state": "held", "reason": "cleanup disabled or work is unsettled"}
        if automatic:
            # Only a cheap admission hint belongs before the writer fence.
            # Core can update housekeeping while idle; a complete stamped
            # preview here would repeatedly fail on that normal activity.
            from data_lifecycle import analyze
            with ExitStack() as hint:
                db = hint.enter_context(data.readonly(core))
                flow_db = hint.enter_context(data.readonly(flow)) if flow else None
                retired = {r[0] for r in db.execute("SELECT id FROM retired_job_identities")} if "retired_job_identities" in data.tables(db) else set()
                candidates = {r[0] for r in db.execute("SELECT job FROM cancelled_jobs")} - retired - data.operational_jobs(db)
                lifecycle = analyze(db, flow_db)
                unretired = candidates if mode == "status" else {
                    row["job"] for row in lifecycle["jobs"] if row["job"] in candidates and row["retire"]}
                consumer_holds = [{"job": row["job"], **hold} for row in lifecycle["jobs"]
                    if row["job"] in candidates for hold in row["holds"]][:16]
            resource_preview = release_resources(core, flow, core.parent, settings, preview=True, backup_roots=backup_roots)
            if not owner_pending and not unretired and resource_preview.get("files", 0) == 0:
                holds = resource_preview.get("holds", []) + consumer_holds
                return {"state": "held" if holds else "idle", "holds": holds[:16],
                        "reason": "resource ownership or cleanup budget hold" if holds else
                                  "no expired lifecycle data or released resources"}
        running = [unit for unit in units if control("is-active", unit)]
        admission_fence = ExitStack()
        try:
            admission_fence.enter_context(fence_admission(core))
        except (sqlite3.OperationalError, ValueError):
            admission_fence.close()
            return {"state": "held", "reason": "work or database writes prevent the maintenance fence"}
        intent_path = host / "data-maintenance.json"
        intent = {"version": 1, "phase": "fencing", "units": units, "running": running, "files": []}
        durable_json(intent_path, intent)
        candidate = host / "retirement-candidate"
        core_locks, flow_locks = ExitStack(), ExitStack()
        try:
            for unit in units:
                control("stop", unit)
            core_locks, flow_locks = lock_sources(core, flow)
            admission_fence.close()
            data.require(idle(core), "unsettled effects or workers prevent maintenance")
            # Shutdown may checkpoint WAL. Preview is bound after every writer is fenced.
            for path in (core, flow):
                if path:
                    with sqlite3.connect(path) as db:
                        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            resumed = owners.resume() if owner_pending else []
            resources = release_resources(core, flow, core.parent, settings, backup_roots=backup_roots)
            if candidate.exists():
                shutil.rmtree(candidate)
            preview = data.preview(core, flow, mode=mode, source=source, backup_root=archive_root)
            data.require(not preview["holds"], "retirement is held by active consumers")
            if not preview["retire_jobs"] or not preview["work_changes"]:
                intent.update(phase="complete", resource_cleanup=resources, resumed_owners=resumed)
                durable_json(intent_path, intent)
                core_locks.close()
                flow_locks.close()
                for unit in reversed(running):
                    control("start", unit)
                return {"state": "complete", "resource_cleanup": resources, "resumed_owners": resumed,
                        "database_changes": False, "reason": "no canceled job data to remove"}
            owner_plan = owners.prepare(core, flow, preview["retire_jobs"], preview["preview_sha256"], settings) if owners else None
            built = data.build(core, flow, candidate, expected_preview=preview["preview_sha256"],
                               mode=mode, source=source, backup_root=archive_root,
                               reserve_bytes=storage_policy(settings)["free_space_reserve_bytes"])
            data.validate(candidate)
            approval = {"version": 1, "action": "retire-runtime-data", "host_id": config["host_id"],
                        "hub_id": config["hub_id"], "selected": selected,
                        "preview_sha256": preview["preview_sha256"], "candidate_sha256": built["candidate_sha256"],
                        "owner_plan_sha256": data.digest(owner_plan)}
            approval_path = candidate / "approval.json"
            durable_json(approval_path, approval)
            signature = candidate / "approval.sig"
            subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", host / "keys/approval.pem",
                            "-in", approval_path, "-out", signature], check=True, capture_output=True)
            subprocess.run(["openssl", "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", host / "approval.pub",
                            "-in", approval_path, "-sigfile", signature], check=True, capture_output=True)
            data.require(read_json(host / "journal.json") == journal, "host selection changed")
            fresh = data.preview(core, flow, mode=mode, source=source, backup_root=archive_root)
            data.require(fresh["preview_sha256"] == preview["preview_sha256"], "consumer holds changed")
            for label, original in (("core", core), ("flow", flow)):
                if original:
                    backup = original.with_name(original.name + ".retirement-backup")
                    data.require(not backup.exists(), "unreconciled compact backup")
                    intent["files"].append({"path": str(original), "backup": str(backup),
                        "candidate": str(candidate / built["candidates"][label]["name"])})
            intent.update(phase="prepared", approval=approval, signature=signature.read_bytes().hex(),
                          backup=built["backup"], owner_plan=owner_plan)
            durable_json(intent_path, intent)
            for entry in intent["files"]:
                original = Path(entry["path"])
                for suffix in ("-wal", "-shm"):
                    Path(str(original) + suffix).unlink(missing_ok=True)
                os.replace(original, entry["backup"])
                os.replace(entry["candidate"], original)
                sync_directory(original.parent)
            intent["phase"] = "installed"
            durable_json(intent_path, intent)
            core_locks.close()
            control("start", config["unit"])
            check_health(host, selected)
            # A validation instance admits no writes and runs no workers. Stop
            # it before committing the boundary after which rollback would lose
            # newly admitted work. Recovery of verified always keeps the compact
            # dataset, including when normal startup's acknowledgement is lost.
            control("stop", config["unit"])
            intent["phase"] = "verified"
            durable_json(intent_path, intent)
            intent["owner_cleanup"] = owners.apply(owner_plan) if owner_plan else None
            durable_json(intent_path, intent)
            released_resources = release_resources(core, flow, core.parent, settings, backup_roots=backup_roots)
            if config["unit"] in running:
                control("start", config["unit"])
                check_health(host, selected)
            released = sum(Path(entry["backup"]).stat().st_size for entry in intent["files"])
            for entry in intent["files"]:
                Path(entry["backup"]).unlink()
                sync_directory(Path(entry["backup"]).parent)
            intent.update(phase="complete", released_file_bytes=released,
                          candidate_bytes=sum(value["bytes"] for value in built["candidates"].values()))
            durable_json(intent_path, intent)
            flow_locks.close()
            for unit in reversed(running):
                if unit != config["unit"]:
                    control("start", unit)
            shutil.rmtree(candidate)
            return {"state": "complete", "removed_file_bytes": released - intent["candidate_bytes"],
                    "available_bytes": shutil.disk_usage(host).free, "preview_sha256": preview["preview_sha256"],
                    "resource_cleanup": [resources, released_resources], "backup": built["backup"],
                    "owner_cleanup": intent["owner_cleanup"]}
        except BaseException:
            # Recover from partial coordinated replacement before any writer resumes.
            core_locks.close()
            flow_locks.close()
            admission_fence.close()
            recover(host, control, owners)
            raise
        finally:
            core_locks.close()
            flow_locks.close()
            admission_fence.close()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("host", type=Path)
    cli.add_argument("--source", required=True, type=Path)
    cli.add_argument("--writer", action="append", default=[])
    cli.add_argument("--mode", choices=("status", "lifecycle", "runtime"), default="lifecycle")
    cli.add_argument("--apply", action="store_true")
    cli.add_argument("--automatic", action="store_true")
    args = cli.parse_args()
    os.umask(0o077)
    if not (args.apply or args.automatic):
        host = args.host.resolve()
        selected = read_json(host / "journal.json")["selected"]
        result = data.preview(host / "datasets" / selected["dataset_id"] / "coordination.sqlite",
                              host / "flow/flow.sqlite", mode=args.mode, source=args.source)
    else:
        result = maintain(args.host, args.source, args.writer, args.mode, args.automatic)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
