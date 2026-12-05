"""Flow-owned cancellation backup and dataset retirement coordination.

Core authenticates the owner and cancellation before dispatching this utility.
The receiver durably queues its request, reports admission, then wakes the
independent host utility. Each dataset owner exports and clears its own records.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time


TOOL = "flow.job-retire.v1"


def policy(path):
    path = Path(path)
    stat = path.stat()
    if path.is_symlink() or stat.st_uid != os.getuid() or stat.st_mode & 0o077:
        raise ValueError("retirement policy must be private and owned by the Flow service")
    value = json.loads(path.read_text())
    if value.get("version") != 1:
        raise ValueError("unsupported retirement policy")
    host = Path(value["host"]).resolve(strict=True)
    source = Path(value["source"]).resolve(strict=True)
    config = json.loads((host / "host.json").read_text())
    if Path(config["repository"]).resolve() != source:
        raise ValueError("retirement policy names a different project")
    value["host"], value["source"] = str(host), str(source)
    value["unit"] = "ascin-data-maintenance-" + hashlib.sha256(str(host).encode()).hexdigest()[:16] + ".service"
    return value


def enqueue(work, path):
    expected = work.get("retirement_request")
    job = work["input"].get("job")
    if not expected or expected.get("job") != job or expected.get("cancelled") is not True:
        raise ValueError("Core-authorized cancellation is required for retirement")
    if not path:
        return {"job": job, "state": "blocked", "reason": "host retirement utility is not enrolled"}
    configured = policy(path)
    directory = Path(configured["host"]) / "flow" / "job-retirements"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    key = hashlib.sha256(work["id"].encode()).hexdigest()
    destination = directory / (key + ".json")
    record = {"version": 1, "request": work["id"], "job": job, "actor": expected["actor"], "state": "queued"}
    if destination.exists():
        prior = json.loads(destination.read_text())
        if any(prior.get(field) != record[field] for field in ("request", "job", "actor")):
            raise ValueError("retirement request identity changed")
    else:
        # Reuse the source-owned atomic private record publisher.
        from runtime_install import atomic_record
        atomic_record(destination, record, private=True)
    return {"job": job, "request": key, "state": "queued", "backup_required": True}


def wake(path):
    """Called after receiver acknowledgement, never during the owning tool turn."""
    if not path:
        return
    configured = policy(path)
    directory = Path(configured["host"]) / "flow" / "job-retirements"
    if not directory.exists() or not any(json.loads(item.read_text()).get("state") == "queued"
                                          for item in directory.glob("*.json")):
        return
    subprocess.run(["systemctl", "--user", "start", "--no-block", configured["unit"]],
                   check=True, capture_output=True, timeout=5)


def mark_requests(host, result):
    if result.get("state") != "complete":
        return
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    from host_journal import durable_json
    import runtime_data as data
    selected = json.loads((host / "journal.json").read_text())["selected"]
    core = host / "datasets" / selected["dataset_id"] / "coordination.sqlite"
    directory = host / "flow" / "job-retirements"
    if not directory.exists():
        return
    with data.readonly(core) as db:
        for path in directory.glob("*.json"):
            request = json.loads(path.read_text())
            if request["state"] == "queued" and db.execute(
                    "SELECT 1 FROM retired_job_identities WHERE id=?", (request["job"],)).fetchone():
                request.update(state="complete", completed_ms=int(time.time() * 1000),
                               maintenance_receipt=str(host / "data-maintenance.json"))
                durable_json(path, request)


class DatasetOwners:
    """Coordinate owner providers without interpreting their private SQL rows."""
    def __init__(self, host, source, backup_root=None, runtime_source=None):
        self.host, self.source = Path(host).resolve(), Path(source).resolve()
        self.runtime_source = Path(runtime_source).resolve() if runtime_source else Path(__file__).resolve().parents[1]
        self.backups = Path(backup_root).resolve() if backup_root else self.source / ".ascin/job-backups"
        self.backups.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.backups.stat().st_uid != os.getuid() or self.backups.stat().st_mode & 0o077:
            raise ValueError("job-backup root must be private and owned by the Flow service")
        self.plans = self.host / "flow/job-retirements/plans"
        self.plans.mkdir(parents=True, exist_ok=True, mode=0o700)
        sys.path.insert(0, str(self.runtime_source / "src"))

    def save(self, plan):
        from host_journal import durable_json
        durable_json(Path(plan["plan_path"]), plan)

    @staticmethod
    def provider(owner):
        import native_receiver
        import thread_relay
        import callback_inbox
        return {"native-receiver": native_receiver.job_data_operation,
                "thread-relay": thread_relay.job_data_operation,
                "callback-inbox": callback_inbox.job_data_operation}[owner]

    def prepare(self, core, flow, jobs, preview_sha256, settings):
        import runtime_data as data
        from file_retirement import export_files
        from storage_cleanup import job_file_candidates, policy as storage_policy
        reserve = storage_policy(settings)["free_space_reserve_bytes"]
        key = data.digest([str(core), sorted(jobs), preview_sha256])
        plan = {"version": 1, "state": "prepared", "jobs": sorted(jobs), "core": str(core),
                "flow": str(flow) if flow else None, "settings": settings,
                "owners": [], "files": [], "paths": {}, "plan_path": str(self.plans / (key + ".json"))}
        directory = self.backups / "owners" / key
        with data.readonly(core) as db:
            paths = job_file_candidates(db, jobs, Path(core).parent)
        for job, owned in paths.items():
            if owned:
                plan["files"].append(export_files(core, job, owned, directory / "files", fenced=True, reserve_bytes=reserve))
                plan["paths"][job] = owned
        stores = [("native-receiver", self.host / "native-receiver" / relative)
                  for relative in ("delivery.sqlite", "production-batches/delivery.sqlite", "disposable-batches/delivery.sqlite")]
        stores.extend((("thread-relay", self.host / "flow/desktop-relay/receipts.sqlite"),
                       ("callback-inbox", self.host / "flow/disposable-callback/inbox.sqlite")))
        for owner, path in stores:
            if not path.is_file():
                continue
            operation = self.provider(owner)
            preview = operation("preview", path, core, jobs)
            if preview["records"]:
                archive = operation("export", path, core, jobs,
                    directory=directory / hashlib.sha256(str(path).encode()).hexdigest()[:16],
                    fenced=True, reserve_bytes=reserve)
                operation("verify", path, core, jobs, descriptor=archive)
                plan["owners"].append({"owner": owner, "dataset": str(path), "backup": archive})
        self.save(plan)
        return plan

    def file_candidates(self, plan):
        import runtime_data as data
        from storage_cleanup import bounded_rollback, discover_resources
        state = Path(plan["core"]).parent
        journal = json.loads((self.host / "journal.json").read_text())
        protected = {"version": 1, "consumers": [{"consumer": "release:" + str(item["generation"]),
            "reason": "selected or bounded rollback release", "release_event": "release replaced and window elapsed",
            "artifact_sha256s": [item["artifact_sha256"]]} for item in bounded_rollback(journal, plan["settings"],
                journal_mtime=(self.host / "journal.json").stat().st_mtime)]}
        manifest = state / "storage-consumers.json"
        if manifest.exists():
            protected["consumers"].extend(json.loads(manifest.read_text())["consumers"])
        lifecycle = {"jobs": [{"job": job, "explicit_cancel": True, "retire": True,
                              "holds": [], "cache_cleanup": False} for job in plan["jobs"]]}
        with data.readonly(plan["core"]) as db:
            found = discover_resources(db, state, lifecycle, protected=protected, backups=plan["files"])
        candidates = found["candidates"]
        # Producer rows have now moved into Core's backup. Exact archived log
        # paths retain their ownership even after those rows leave the database.
        for job, paths in plan["paths"].items():
            for name in paths:
                path = Path(name)
                if path.parent == state / "logs" and path.exists() and not any(item["path"] == name for item in candidates):
                    candidates.append({"path": name, "kind": "diagnostic", "job": job, "consumer": job,
                        "explicit_cancel": True, "released": True, "release_event": "canceled job backed up"})
        return {"candidates": candidates, "protected": protected, "roots": found["roots"]}

    def pending(self):
        for path in self.plans.glob("*.json"):
            plan = json.loads(path.read_text())
            if plan["state"] in ("committed", "pending-files", "held-runtime"):
                if any(not owner.get("removed") for owner in plan["owners"]) or self.file_candidates(plan)["candidates"]:
                    return True
        return False

    def apply(self, plan):
        from storage_cleanup import cleanup
        plan = json.loads(Path(plan["plan_path"]).read_text())
        import runtime_data as data
        with data.readonly(plan["core"]) as core:
            for job in plan["jobs"]:
                data.require(core.execute("SELECT 1 FROM retired_job_identities WHERE id=?", (job,)).fetchone(),
                             "dataset owners cannot remove before Core commits the canceled job retirement")
        plan["state"] = "committed"
        self.save(plan)
        for owner in plan["owners"]:
            if not owner.get("removed"):
                owner["result"] = self.provider(owner["owner"])("remove", owner["dataset"],
                    plan["core"], plan["jobs"], descriptor=owner["backup"], fenced=True)
                owner["removed"] = True
                self.save(plan)
        found = self.file_candidates(plan)
        result = {"resources": [], "files": 0}
        if found["candidates"] and found["roots"]:
            def recheck(candidate):
                return any(item["path"] == candidate["path"] for item in self.file_candidates(plan)["candidates"])
            result = cleanup(found["candidates"], found["protected"], plan["settings"], roots=found["roots"],
                             preview=False, fenced=True, recheck=recheck, backups=plan["files"], backup_roots=[self.backups])
        remaining = self.file_candidates(plan)["candidates"]
        retained = any(Path(path).exists() for paths in plan["paths"].values() for path in paths)
        plan.update(state="pending-files" if remaining else "held-runtime" if retained else "complete", cleanup=result)
        self.save(plan)
        return {"plan": plan["plan_path"], "state": plan["state"], "cleanup": result}

    def resume(self):
        results = []
        for path in self.plans.glob("*.json"):
            plan = json.loads(path.read_text())
            if plan["state"] in ("committed", "pending-files", "held-runtime"):
                if any(not owner.get("removed") for owner in plan["owners"]) or self.file_candidates(plan)["candidates"]:
                    results.append(self.apply(plan))
        return results


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("host", type=Path)
    cli.add_argument("--source", required=True, type=Path)
    cli.add_argument("--runtime-source", type=Path, default=Path(__file__).resolve().parents[1])
    cli.add_argument("--writer", action="append", default=[])
    cli.add_argument("--backup-root", type=Path)
    cli.add_argument("--apply", action="store_true")
    cli.add_argument("--automatic", action="store_true")
    args = cli.parse_args()
    os.umask(0o077)
    runtime_source = args.runtime_source.resolve(strict=True)
    if runtime_source != Path(__file__).resolve().parents[1]:
        raise ValueError("retirement runtime must execute its pinned source entry point")
    sys.path.insert(0, str(runtime_source / "src"))
    import runtime_maintenance as maintenance
    # Database owners implement their own cancellation/backup/removal policies.
    # The host coordinator supplies service fencing and the validated cutover.
    if not (args.apply or args.automatic):
        import runtime_data as data
        host = args.host.resolve()
        selected = json.loads((host / "journal.json").read_text())["selected"]
        result = data.preview(host / "datasets" / selected["dataset_id"] / "coordination.sqlite",
                              host / "flow/flow.sqlite", mode="lifecycle", source=runtime_source,
                              backup_root=args.backup_root)
    else:
        owners = DatasetOwners(args.host, args.source, args.backup_root, runtime_source)
        result = maintenance.maintain(args.host, runtime_source, args.writer, "lifecycle", args.automatic,
                                     backup_root=owners.backups, owners=owners)
        mark_requests(args.host.resolve(), result)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
