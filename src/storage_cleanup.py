"""Bounded resource retirement shared by lifecycle maintenance and trim.

Candidates are explicit ownership decisions, never a recursive wildcard scan.
The caller holds its maintenance fence and supplies a fresh consumer manifest.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import time


DEFAULTS = {
    "cleanup_enabled": True,
    "free_space_reserve_bytes": 2 * 1024**3,
    "admission_bytes": 512 * 1024**2,
    "reclaim_max_bytes": 1024**3,
    "reclaim_max_files": 128,
    "diagnostic_seconds": 0,
    "diagnostic_bytes": 0,
    "rollback_seconds": 86400,
    "rollback_count": 1,
}
KINDS = {"artifact", "environment", "build-cache", "rehearsal-cache", "diagnostic", "retired-dataset"}


def policy(settings=None):
    supplied = settings or {}
    if "storage" in supplied:
        supplied = supplied["storage"]
    if not isinstance(supplied, dict) or set(supplied) - DEFAULTS.keys():
        raise ValueError("invalid central storage settings")
    value = DEFAULTS | supplied
    if type(value["cleanup_enabled"]) is not bool:
        raise ValueError("cleanup_enabled must be boolean")
    if any(type(v) is not int or v < 0 for k, v in value.items() if k != "cleanup_enabled"):
        raise ValueError("storage budgets must be nonnegative integers")
    if not 1 <= value["reclaim_max_files"] <= 10000 or not value["reclaim_max_bytes"] or not value["admission_bytes"]:
        raise ValueError("positive bounded admission and reclamation budgets required")
    if value["rollback_count"] > 1 or value["rollback_seconds"] > 31 * 86400:
        raise ValueError("rollback retention exceeds one release or 31 days")
    if value["free_space_reserve_bytes"] + value["admission_bytes"] > 2**64 - 1:
        raise ValueError("storage budget overflows")
    return value


def _absolute(path):
    value = Path(path)
    if not value.is_absolute() or ".." in value.parts or value.resolve() != value:
        raise ValueError("storage paths must be absolute, canonical and free of symlinks")
    return value


def _intersects(left, right):
    return left == right or left in right.parents or right in left.parents


def _inventory(path, device):
    """Measure without following links or crossing a filesystem/mount boundary."""
    st = path.lstat()
    if stat.S_ISLNK(st.st_mode) or st.st_dev != device or path.is_mount():
        raise ValueError("resource contains a symlink, mount or filesystem boundary")
    files, logical, allocated = 0, 0, 0
    if stat.S_ISREG(st.st_mode):
        return 1, st.st_size, st.st_blocks * 512 if st.st_nlink == 1 else 0
    if not stat.S_ISDIR(st.st_mode):
        raise ValueError("resource contains a nonregular object")
    for child in path.iterdir():
        child_files, child_logical, child_allocated = _inventory(child, device)
        files += child_files
        logical += child_logical
        allocated += child_allocated
    return files, logical, allocated


def _mounts():
    result = []
    path = Path("/proc/self/mountinfo")
    if path.exists():
        for line in path.read_text().splitlines():
            encoded = line.split()[4]
            decoded = re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), encoded)
            result.append(Path(decoded))
    return result


def _chunk(path, device, max_files, max_bytes):
    """Choose leaf files under one released resource; repeated calls make progress."""
    selected, used = [], 0
    pending = [path]
    directories = []
    while pending:
        child = pending.pop()
        st = child.lstat()
        if stat.S_ISDIR(st.st_mode):
            directories.append(child)
            pending.extend(sorted(child.iterdir(), reverse=True))
        elif len(selected) < max_files and used + st.st_size <= max_bytes:
            selected.append(child)
            used += st.st_size
    return selected, sorted(directories, key=lambda item: len(item.parts), reverse=True), used


def _contains_backup(path):
    manifests = path.rglob("*.manifest.json") if path.is_dir() else [path] if path.name.endswith(".manifest.json") else []
    for manifest in manifests:
        if manifest.is_symlink() or manifest.stat().st_size > 1024 * 1024:
            continue
        try:
            value = json.loads(manifest.read_bytes())
            if value.get("retention") == "preserve; never automatically delete":
                return True
        except (OSError, ValueError, AttributeError):
            continue
    return False


def cleanup(candidates, protected, settings=None, *, roots, preview=True, fenced=False, recheck=None, backups=(), backup_roots=()):
    """Return one short receipt; apply only released resources under declared roots.

    Each candidate needs path/kind/consumer/released/release_event. Protected is a
    version-1 consumer manifest with consumer/reason/release_event and paths.
    Recheck(candidate) must confirm the consumer decision immediately before each
    deletion. Runtime maintenance should recompute its lifecycle analysis there.
    """
    limits = policy(settings)
    roots = [_absolute(root) for root in roots]
    if not roots or any(not root.is_dir() for root in roots):
        raise ValueError("existing owned resource roots are required")
    if not isinstance(protected, dict) or protected.get("version") != 1 or not isinstance(protected.get("consumers"), list):
        raise ValueError("versioned current consumer manifest required")
    consumers, paths, digests = set(), [], set()
    archive_roots = [_absolute(path) for path in backup_roots]
    archive_roots.extend(_absolute(Path(backup[key]).parent) for backup in backups for key in ("manifest_path", "archive_path"))
    for hold in protected["consumers"]:
        if any(not isinstance(hold.get(key), str) or not hold[key] for key in ("consumer", "reason", "release_event")):
            raise ValueError("each hold requires consumer, reason and release_event")
        consumers.add(hold["consumer"])
        paths.extend(_absolute(path) for path in hold.get("paths", []))
        digests.update(hold.get("artifact_sha256s", []))
    if not preview and (not fenced or not callable(recheck)):
        raise ValueError("apply requires a maintenance fence and a fresh consumer recheck")
    mounts = _mounts()
    result = {"version": 1, "preview": preview, "files": 0, "logical_bytes": 0,
              "estimated_returned_bytes": 0, "returned_bytes": 0, "resources": [], "holds": []}
    diagnostic_bytes = 0
    observed = set()
    before = {root: shutil.disk_usage(root).free for root in roots}
    for candidate in candidates:
        path = _absolute(candidate["path"])
        if any(_intersects(path, prior) for prior in observed):
            raise ValueError("overlapping or repeated resource candidates")
        observed.add(path)
        owner = next((root for root in roots if root in path.parents), None)
        if owner is None or candidate.get("kind") not in KINDS:
            raise ValueError("candidate outside declared roots or unknown resource class")
        reason = None
        if not limits["cleanup_enabled"]:
            reason = "automatic cleanup disabled"
        elif candidate.get("released") is not True or not candidate.get("consumer") or not candidate.get("release_event"):
            reason = "consumer release is unproven"
        elif candidate["consumer"] in consumers or any(_intersects(path, keep) for keep in paths):
            reason = "live consumer protects resource"
        elif candidate.get("sha256") in digests:
            reason = "live consumer protects immutable bytes"
        elif any(path == mount or path in mount.parents for mount in mounts):
            reason = "resource contains a mounted filesystem"
        elif any(_intersects(path, root) for root in archive_roots) or _contains_backup(path):
            reason = "durable job backups are excluded from automatic cleanup"
        cache = candidate.get("kind") in {"build-cache", "rehearsal-cache", "environment"} and candidate.get("reproducible") is True
        if reason is None and not cache:
            from file_retirement import backup_covers
            if candidate.get("explicit_cancel") is not True or not candidate.get("job"):
                reason = "job data requires explicit cancellation before removal"
            elif not backup_covers(backups, candidate["job"], path):
                reason = "job data requires its owner's verified external file backup"
        if not path.exists():
            result["resources"].append({"path": str(path), "outcome": "already-absent"})
            continue
        if reason is None:
            files, logical, allocated = _inventory(path, owner.stat().st_dev)
            selected, directories, selected_bytes = _chunk(
                path, owner.stat().st_dev, limits["reclaim_max_files"] - result["files"],
                limits["reclaim_max_bytes"] - result["logical_bytes"])
            partial = len(selected) < files
            if partial and not selected:
                reason = "bounded reclamation budget exhausted; increase byte budget if a single file exceeds the limit"
            if candidate["kind"] == "artifact":
                digest = candidate.get("sha256")
                if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest) or not path.is_file():
                    raise ValueError("artifact deletion requires a verified digest-addressed file")
                if path.name not in (digest, "import-" + digest):
                    raise ValueError("artifact filename differs from its digest")
                with path.open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                        raise ValueError("artifact digest differs from its release decision")
            if candidate["kind"] == "diagnostic" and reason is None:
                age = max(0, time.time() - path.stat().st_mtime)
                # Retain diagnostics only while BOTH configured limits allow it.
                if age < limits["diagnostic_seconds"] and diagnostic_bytes + logical <= limits["diagnostic_bytes"]:
                    diagnostic_bytes += logical
                    reason = "bounded optional diagnostics retained"
        if reason is not None:
            result["holds"].append({"path": str(path), "consumer": candidate.get("consumer"), "reason": reason})
            continue
        identity = path.lstat()
        selected_allocated = sum(child.lstat().st_blocks * 512 if child.lstat().st_nlink == 1 else 0 for child in selected)
        if not preview:
            if not recheck(candidate):
                result["holds"].append({"path": str(path), "consumer": candidate["consumer"], "reason": "consumer changed before deletion"})
                continue
            if not cache and not backup_covers(backups, candidate["job"], path):
                raise ValueError("job file backup changed before removal")
            if path.resolve() != path or path.lstat() != identity:
                raise ValueError("resource changed during consumer recheck")
            _inventory(path, owner.stat().st_dev)
            for child in selected:
                child.unlink()
            for directory in directories:
                try:
                    directory.rmdir()
                except OSError as error:
                    import errno
                    if error.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                        raise
            if path.parent.exists():
                fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        result["files"] += len(selected)
        result["logical_bytes"] += selected_bytes
        result["estimated_returned_bytes"] += selected_allocated
        result["resources"].append({"path": str(path), "consumer": candidate["consumer"],
                                    "release_event": candidate["release_event"],
                                    "outcome": ("eligible-partial" if partial else "eligible") if preview else ("partial" if partial else "removed")})
    # Count each filesystem once; hard links do not falsely claim reclaimed bytes.
    devices = set()
    for root in roots:
        if root.stat().st_dev not in devices:
            devices.add(root.stat().st_dev)
            result["returned_bytes"] += max(0, shutil.disk_usage(root).free - before[root])
    return result


def bounded_rollback(journal, settings=None, *, now=None, journal_mtime=None):
    """Protect selected and pending generations plus at most one predecessor."""
    limits = policy(settings)
    selected = journal.get("selected") or {}
    protected = [selected] if selected else []
    transactions = journal.get("transactions", {})
    pending = transactions.get(journal.get("pending"), {})
    protected.extend(value for key in ("previous", "target") if (value := pending.get(key)))
    confirmed = next((tx for tx in transactions.values()
                      if tx.get("phase") == "confirmed" and tx.get("target") == selected), {})
    started = confirmed.get("interruption_started")
    confirmed_at = confirmed.get("confirmed_unix", started / 10**9 if isinstance(started, int) else journal_mtime)
    # Legacy journals have no timestamp. The caller supplies their file mtime;
    # callers inspecting only an in-memory selection retain one safe predecessor.
    age = max(0, (time.time() if now is None else now) - confirmed_at) if confirmed_at is not None else 0
    if limits["rollback_count"] and age < limits["rollback_seconds"]:
        prior = [value for tx in transactions.values() if (value := tx.get("previous"))
                 and value.get("generation", -1) < selected.get("generation", 0)]
        if prior:
            protected.append(max(prior, key=lambda value: value.get("generation", -1)))
    return protected


def _dataset_process_hold(dataset):
    """Inspect the owning user's processes, including open/mapped/deleted files."""
    for process in Path("/proc").iterdir():
        if not process.name.isdigit():
            continue
        relevant = True
        try:
            if process.stat().st_uid != os.getuid():
                continue
            arguments = (process / "cmdline").read_bytes().decode(errors="replace").split("\0")
            relevant = any("ascin" in argument.lower() or str(dataset.parent.parent) in argument for argument in arguments)
            if any((part := argument.split("=", 1)[-1]) == str(dataset) or part.startswith(str(dataset) + "/") for argument in arguments):
                return "process " + process.name + " names the dataset in its command"
            for link in [process / "cwd", process / "exe", *(process / "fd").iterdir()]:
                try:
                    target = os.readlink(link).removesuffix(" (deleted)")
                except FileNotFoundError:
                    continue
                # Maintenance itself holds this barrier across deletion. Every
                # other FD, including its own open SQLite connection, is a hold.
                if process.name == str(os.getpid()) and target == str(dataset / "hub.lock"):
                    continue
                if target == str(dataset) or target.startswith(str(dataset) + "/"):
                    return "process " + process.name + " holds a dataset file or working directory"
            if str(dataset) + "/" in (process / "maps").read_text(errors="replace"):
                return "process " + process.name + " maps a dataset file"
        except FileNotFoundError:
            continue
        except PermissionError:
            # Session helpers and privileged terminals can deny ptrace-style
            # inspection. Managed consumers must honor hub.lock; any process
            # naming Ascin or this host must also remain fully inspectable.
            if relevant:
                return "Ascin or host process inspection is unavailable"
    return None


def _dataset_unit_hold(dataset):
    # Persistent and transient user service definitions are future consumers
    # even when their process has not yet opened the dataset.
    for root in (Path.home() / ".config/systemd/user", Path("/run/user") / str(os.getuid()) / "systemd"):
        if not root.exists():
            continue
        for unit in root.rglob("*.service"):
            try:
                if unit.stat().st_size > 256 * 1024:
                    return "user unit exceeds bounded reference inspection"
                if str(dataset) in unit.read_text(errors="replace"):
                    return "user service unit still names the dataset"
            except FileNotFoundError:
                continue
            except PermissionError:
                return "user unit reference inspection is unavailable"
    return None


def discover_host_datasets(host, journal, settings=None, *, journal_mtime=None, now=None, owned_locks=(), protected=None):
    """Nominate only confirmed obsolete host payloads; preserve small identity metadata."""
    import fcntl
    host = _absolute(host)
    directory = host / "datasets"
    result = {"candidates": [], "roots": [], "holds": []}
    if not directory.exists():
        return result
    _absolute(directory)
    protected_paths = [_absolute(path) for hold in (protected or {}).get("consumers", []) for path in hold.get("paths", [])]
    protected_consumers = {hold.get("consumer") for hold in (protected or {}).get("consumers", [])}
    protected_ids = {row["dataset_id"] for row in bounded_rollback(journal, settings, now=now,
                   journal_mtime=journal_mtime) if row.get("dataset_id")}
    known = {row["dataset_id"] for transaction in journal.get("transactions", {}).values()
             if transaction.get("phase") == "confirmed"
             for key in ("previous", "target") if (row := transaction.get(key)) and row.get("dataset_id")}
    result["roots"].append(str(directory))
    for identifier in sorted(known - protected_ids):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,63}", identifier):
            raise ValueError("invalid journal dataset identity")
        dataset = directory / identifier
        if not dataset.exists():
            continue
        consumer = "dataset:" + identifier
        reason = None
        try:
            _absolute(dataset)
            identity = dataset / "dataset.json"
            if consumer in protected_consumers or any(_intersects(dataset, path) for path in protected_paths):
                reason = "declared consumer still holds the dataset"
            elif identity.is_symlink() or json.loads(identity.read_text()) != {"hub_id": journal["hub_id"], "dataset_id": identifier}:
                reason = "dataset identity differs from the host journal"
            else:
                if str(dataset) not in owned_locks:
                    # Preview never creates or changes an old dataset's lock.
                    try:
                        fd = os.open(dataset / "hub.lock", os.O_RDONLY | os.O_NOFOLLOW)
                    except FileNotFoundError:
                        fd = None
                    if fd is not None:
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        finally:
                            os.close(fd)
                reason = _dataset_process_hold(dataset) or _dataset_unit_hold(dataset)
        except (OSError, ValueError):
            reason = "dataset ownership or exclusive lock is unavailable"
        if reason:
            result["holds"].append({"path": str(dataset), "consumer": consumer, "reason": reason})
            continue
        # Keep dataset.json, rollout metadata, settings and every unknown/source
        # entry. A partial byte-limited pass must preserve identity for its retry.
        for name in ("coordination.sqlite", "coordination.sqlite-wal", "coordination.sqlite-shm", "artifacts", "logs"):
            if (dataset / name).exists():
                result["holds"].append({"path": str(dataset / name), "consumer": consumer,
                    "reason": "owning utility must back up explicitly canceled job data before database or file retirement"})
        for name in ("build", "release-checks", "checkouts", "checks"):
            payload = dataset / name
            if payload.exists():
                result["candidates"].append({"path": str(payload), "kind": "build-cache", "reproducible": True,
                    "consumer": consumer, "released": True,
                    "release_event": "confirmed host selection and rollback window released dataset",
                    "dataset_root": str(dataset)})
    return result


def discover_resources(core, state, lifecycle, *, protected=None, backups=()):
    """Map proven lifecycle decisions to exact Core-owned paths, never siblings.

    Artifact references remain live until the database retirement actually drops
    them. This prevents an early individual checkpoint from discarding the small
    reviewed input package that the pending combined run still needs.
    """
    state = _absolute(state)
    protected = protected or {"version": 1, "consumers": []}
    candidates = []
    jobs = {item["job"]: item for item in lifecycle.get("jobs", [])
            if item.get("cache_cleanup") or (item.get("explicit_cancel") and item.get("retire") and not item.get("holds"))}
    settled = {"succeeded", "failed", "interrupted", "cancelled", "expired"}
    for invocation, job, call_state in core.execute("SELECT id,job,state FROM calls"):
        if job not in jobs or call_state not in settled:
            continue
        if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", invocation):
            continue
        event = jobs[job].get("checkpoint") or "lifecycle-consumers-released"
        for relative, kind in [(f"build/call-{invocation}", "build-cache"),
                               (f"release-checks/{invocation}", "rehearsal-cache"),
                               (f"checkouts/call-{invocation}", "build-cache"),
                               (f"logs/call-{invocation}.log", "diagnostic")]:
            path = state / relative
            if path.exists():
                if kind == "diagnostic":
                    from file_retirement import backup_covers
                    if not jobs[job].get("explicit_cancel") or not jobs[job].get("retire") or not backup_covers(backups, job, path):
                        continue
                elif not jobs[job].get("cache_cleanup"):
                    continue
                candidates.append({"path": str(path), "kind": kind, "consumer": job,
                                   "released": True, "release_event": event, "invocation": invocation,
                                   "reproducible": kind != "diagnostic", "job": job,
                                   "explicit_cancel": jobs[job].get("explicit_cancel", False)})
    tables = {row[0] for row in core.execute("SELECT name FROM sqlite_master UNION SELECT name FROM sqlite_temp_master")}
    digests = set()
    for table, query in [("calls", "SELECT artifact_sha256 FROM calls WHERE artifact_sha256 IS NOT NULL"),
                         ("native_pins", "SELECT digest FROM native_pins"),
                         ("native_runtime", "SELECT digest FROM native_runtime WHERE digest IS NOT NULL"),
                         ("live_transfer_blobs", "SELECT sha256 FROM live_transfer_blobs")]:
        if table in tables:
            digests.update(row[0] for row in core.execute(query))
    def protect_value(value):
        if isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value):
            digests.add(value)
        elif isinstance(value, dict):
            for child in value.values():
                protect_value(child)
        elif isinstance(value, list):
            for child in value:
                protect_value(child)
    for table, query in [("case_record_revisions", "SELECT content FROM case_record_revisions"),
                         ("logical_cases", "SELECT initial_request FROM logical_cases"),
                         ("instances", "SELECT fields FROM instances"),
                         ("production_batches", "SELECT members FROM production_batches UNION ALL SELECT proof FROM production_batches")]:
        if table in tables:
            for row in core.execute(query):
                protect_value(json.loads(row[0]))
    for hold in protected["consumers"]:
        digests.update(hold.get("artifact_sha256s", []))
    # A running publisher may be between durable file publication and receipt
    # commit. Only its terminal-reference collection can establish orphanhood.
    running = core.execute("SELECT EXISTS(SELECT 1 FROM calls WHERE state='running')").fetchone()[0]
    artifacts = state / "artifacts"
    if not running and artifacts.is_dir():
        for path in artifacts.iterdir():
            digest = path.name.removeprefix("import-")
            if re.fullmatch("[0-9a-f]{64}", digest) and digest not in digests:
                from file_retirement import backup_covers
                for job, entry in jobs.items():
                    if entry.get("explicit_cancel") and entry.get("retire") and backup_covers(backups, job, path):
                        candidates.append({"path": str(path), "kind": "artifact", "sha256": digest,
                                           "consumer": job, "job": job, "explicit_cancel": True, "released": True,
                                           "release_event": "canceled job backed up; no remaining artifact consumer"})
                        break
    roots = [str(state / name) for name in ("build", "release-checks", "checkouts", "logs", "artifacts")
             if (state / name).is_dir()]
    return {"candidates": candidates, "protected": protected, "roots": roots}


def job_file_candidates(core, jobs, state):
    """Inventory cancellation-owned file bytes before Core removes producer maps.

    Export may include shared bytes; deletion must separately recheck current
    consumers. Operational registry/configuration/identity files are never here.
    """
    state = _absolute(state)
    cancelled = {row[0] for row in core.execute("SELECT job FROM cancelled_jobs")}
    if not set(jobs) <= cancelled:
        raise ValueError("file inventory requires explicit cancellation for each job")
    result = {job: set() for job in jobs}
    for invocation, job, artifact in core.execute("SELECT id,job,artifact_sha256 FROM calls"):
        if job not in result:
            continue
        if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", invocation):
            raise ValueError("invalid owned invocation path")
        log = state / "logs" / ("call-" + invocation + ".log")
        if log.exists():
            result[job].add(str(_absolute(log)))
        if artifact and re.fullmatch("[0-9a-f]{64}", artifact):
            path = state / "artifacts" / artifact
            if path.exists():
                result[job].add(str(_absolute(path)))
    return {job: sorted(paths) for job, paths in result.items()}
