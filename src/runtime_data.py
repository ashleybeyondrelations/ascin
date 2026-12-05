"""Preview and build compact, inactive Core/Flow datasets.

No command in this module changes a serving database. See runtime_maintenance.py
for the separately signed, service-fenced installation operation.
"""
import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time

POLICY_VERSION = 1
TERMINAL = ("succeeded", "failed", "expired", "interrupted", "cancelled")
# Classification is deliberate. New schema tables must be classified here before
# a destructive mode runs. Runtime roots include authority, not case approvals.
RUNTIME = set("""workspace tools source_sets source_members job_types job_actions
receiver_bindings agent_profiles agent_roles agent_actions receiver_credentials
retirement_policy role_completion hub_identity connector_receivers connector_bindings
receiver_operations connector_sources shared_sources git_sources tool_checks queue_defaults
kinds kind_defaults kind_readiness chains chain_access participants grant_managers
dispatch_grants dispatch_origins scoped_roles removed_bindings office_usage
worker_pools workers worker_ready retired_call_identities""".split())
RUNTIME.add("retired_job_identities")
SELECTED = set("""tool_bindings tool_set_bindings composition_bindings composition_intents
grants bridges instances""".split())
WORK = set("""calls jobs assignments assignment_calls tool_revisions tool_revision_validations
tool_sets tool_set_validations tool_set_dependencies compositions composition_members
composition_validations retirement handoffs cancelled_jobs call_lifetimes packets
subscriptions deliveries schedules connector_pins worker_pools workers worker_ready
pool_calls worker_claims bridge_offers imports migration_previews outgoing_transfers
incoming_transfers chain_runs step_bindings assignment_context native_pins batch_drafts
batch_placements batch_units batch_deferrals job_release_manifests batch_followup_groups
batch_followup_children job_shared_sources source_queries shared_git_pins transfer_blobs
transfer_exports transfer_pulls provider_waits invocation_waits assignment_wait_options
poll_source_pins production_eligibility production_batches logical_cases case_record_revisions
batch_case_occurrences batch_member_manifests occurrences continuations occurrence_handoffs
allowance_pauses assignment_usage allowance_extensions job_scratch grant_requests
job_start_here job_source_commits rollout_gate retired_observations compact_flow_status""".split())
WORK.add("receiver_attempts")
FLOW_TABLES = set("""issues steps case_fact_inputs replies published_eligibility case_decisions
originating_threads originating_thread_notices originating_thread_outbox
active_allowance_pauses retired_replies compact_status_publications route_overrides
owner_delivery_status owner_delivery_receipts handoff_rehearsals""".split())

# These are source-owned reusable service scopes, not cases. Preserve their
# original narrow authority so enrollment and owner callbacks work after reset.
OPERATIONAL_JOBS = {"flow-registration": "ascin.development.v1",
    "flow-originating-thread": "ascin.monitor.v1", "provisioning-desktop-release": "ascin.monitor.v1",
    "flow-deployment": "ascin.monitor.v1", "flow-production-batch-deployment": "ascin.monitor.v1",
    "flow-disposable-scope-inbox": "ascin.monitor.v1", "flow-disposable-acceptance-inbox": "ascin.monitor.v1"}


def operational_jobs(db):
    if "job_type" not in columns(db, "jobs"):
        return set()
    result = {r[0] for r in db.execute("SELECT id,job_type FROM jobs") if OPERATIONAL_JOBS.get(r[0]) == r[1]}
    if "subscriptions" in tables(db):
        result.update(r[0] for r in db.execute("""SELECT DISTINCT j.id FROM jobs j JOIN subscriptions s ON s.job=j.id
            WHERE j.job_type='ascin.monitor.v1' AND s.active=1 AND s.tool IN
            ('flow.owner-scope-notice.v1','flow.owner-scope-inbox.v1','flow.owner-acceptance-inbox.v1')"""))
    return result


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def file_digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def ident(value):
    return '"' + value.replace('"', '""') + '"'


def stamp(path):
    result = {}
    for suffix in ("", "-wal"):
        item = Path(str(path) + suffix)
        if item.exists():
            info = item.stat()
            result[suffix or "database"] = {"device": info.st_dev, "inode": info.st_ino,
                "bytes": info.st_size, "mtime_ns": info.st_mtime_ns}
    return result


@contextmanager
def readonly(path):
    db = sqlite3.connect(Path(path).resolve(strict=True).as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        # Explicit read transaction: a WAL-aware consistent view; never immutable=1.
        db.execute("BEGIN")
        yield db
    finally:
        db.close()


def tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}


def columns(db, table):
    return [r[1] for r in db.execute("PRAGMA table_info(" + ident(table) + ")")]


def schema(db):
    return [dict(r) for r in db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type,name")]


def source_reference(root):
    if root is None:
        return {"revision": None, "dirty": None}
    result = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True, check=True)
    dirty = subprocess.check_output(["git", "-C", str(root), "status", "--porcelain"], text=True)
    return {"revision": result.stdout.strip(), "dirty": bool(dirty)}


def fk_groups(db, table):
    groups = {}
    for r in db.execute("PRAGMA foreign_key_list(" + ident(table) + ")"):
        groups.setdefault(r[0], {"table": r[2], "columns": []})["columns"].append((r[3], r[4]))
    return list(groups.values())


class Selection:
    """Small row identity sets, never copies of row outcomes or live temp tables."""
    def __init__(self, db):
        self.db, self.names = db, tables(db)
        self.keep = {table: set() for table in self.names}

    def add(self, table, where="1", args=()):
        if table not in self.names:
            return
        self.keep[table].update(r[0] for r in self.db.execute(
            "SELECT rowid FROM " + ident(table) + " WHERE " + where, args))

    def all(self):
        for table in self.names:
            self.add(table)

    def parent_closure(self):
        # Exact parent provenance only: never pull all child cases merely because
        # a reusable tool/configuration row refers to one historical receipt.
        changed = True
        while changed:
            changed = False
            for child in sorted(self.names):
                if not self.keep[child]:
                    continue
                for fk in fk_groups(self.db, child):
                    parent = fk["table"]
                    require(parent in self.names, "foreign key references unclassified table")
                    pairs = []
                    for left, right in fk["columns"]:
                        if right is None:
                            pk = [r[1] for r in self.db.execute("PRAGMA table_info(" + ident(parent) + ")") if r[5]]
                            require(len(pk) == 1, "unsupported implicit composite foreign key")
                            right = pk[0]
                        pairs.append("p." + ident(right) + "=c." + ident(left))
                    before = len(self.keep[parent])
                    for rowid in self.keep[child]:
                        self.keep[parent].update(r[0] for r in self.db.execute(
                            "SELECT p.rowid FROM " + ident(parent) + " p JOIN " + ident(child)
                            + " c ON " + " AND ".join(pairs) + " WHERE c.rowid=?", (rowid,)))
                    changed |= len(self.keep[parent]) != before

    def cancellation_fences(self):
        if {"jobs", "cancelled_jobs"} <= self.names:
            for row in self.db.execute("SELECT c.rowid,j.rowid FROM cancelled_jobs c JOIN jobs j ON j.id=c.job"):
                if row[1] in self.keep["jobs"]:
                    self.keep["cancelled_jobs"].add(row[0])


def runtime_selection(db):
    select = Selection(db)
    operational = operational_jobs(db)
    for table in RUNTIME | SELECTED:
        if table == "grants":
            # Preserve standing permissions and revocations; case-specific grants
            # expire with their job and cannot become standing authority.
            select.add(table, "job IS NULL")
            for job in operational:
                select.add(table, "job=? AND single_use=0", (job,))
        elif table == "scoped_roles":
            # Role definitions are immutable configuration, not permission grants.
            select.add(table)
        else:
            select.add(table)
    for job in operational:
        select.add("jobs", "id=?", (job,))
        select.add("subscriptions", "job=?", (job,))
        if job == "flow-registration":
            # The enrollment provider uses content-addressed invocation IDs.
            # Keeping just these small registration receipts preserves replay;
            # ordinary case/build history in service scopes still expires.
            select.add("calls", "job=? AND tool='registry.register.v1' AND id LIKE 'enroll-%'", (job,))
    # Authenticated remembered owner policies and their revocations stay together
    # with the exact signed/authenticated source receipts Core validates.
    if "case_record_revisions" in select.names:
        select.add("case_record_revisions", "section LIKE 'restricted/owner-test-policy/%'")
    # Retain the current rollback window rather than every historical publication.
    if "retirement" in select.names:
        select.add("retirement", "rowid IN (SELECT rowid FROM retirement WHERE retain_until>unixepoch() ORDER BY retain_until DESC,rowid DESC LIMIT 1)")
    select.parent_closure()
    select.cancellation_fences()
    return select


def _eligible(db, flow, mode, jobs, issues):
    if mode == "status":
        return set(), set(), []
    if mode == "runtime":
        from data_lifecycle import analyze
        return {r[0] for r in db.execute("SELECT id FROM jobs")} - operational_jobs(db), set(), analyze(db, flow)["jobs"]
    # A caller cannot bypass the lifecycle policy by supplying a settled-looking
    # job name. The parent policy owns checkpoints and shared-consumer decisions.
    from data_lifecycle import analyze
    analysis = analyze(db, flow)
    eligible = {r["job"] for r in analysis["jobs"] if r.get("retire") and not r.get("holds")} - operational_jobs(db)
    requested = set(jobs) if jobs else eligible
    require(requested <= eligible, "requested jobs have not cleared lifecycle consumer holds")
    allowed_issues = {i for r in analysis["jobs"] if r["job"] in requested for i in r.get("issues", [])}
    require(not issues or set(issues) <= allowed_issues, "requested issues have not cleared lifecycle holds")
    return requested, set(issues) if issues else allowed_issues, analysis.get("jobs", [])


def lifecycle_selection(db, retire_jobs):
    """Remove owned rows, then restore exact runtime/remaining-work FK parents."""
    result = Selection(db)
    removed = {t: set() for t in result.names}
    for table in result.names:
        cols = columns(db, table)
        owner = "id" if table == "jobs" else "job" if "job" in cols else None
        if owner and retire_jobs:
            marks = ",".join("?" for _ in retire_jobs)
            removed[table].update(r[0] for r in db.execute("SELECT rowid FROM " + ident(table)
                + " WHERE " + ident(owner) + " IN (" + marks + ")", tuple(sorted(retire_jobs))))
    if "production_batches" in result.names:
        for row in db.execute("SELECT rowid,request FROM production_batches"):
            if json.loads(row[1]).get("batch_job") in retire_jobs:
                removed["production_batches"].add(row[0])
    # Ownership follows child references into retired work, never into retained
    # runtime definitions. This removes case/stage/retry/packet history together.
    changed = True
    while changed:
        changed = False
        for child in result.names - RUNTIME - SELECTED:
            for fk in fk_groups(db, child):
                parent = fk["table"]
                if not removed.get(parent):
                    continue
                pairs = ["c." + ident(left) + "=p." + ident(right) for left, right in fk["columns"]]
                before = len(removed[child])
                for rowid in removed[parent]:
                    removed[child].update(r[0] for r in db.execute("SELECT c.rowid FROM "
                        + ident(child) + " c JOIN " + ident(parent) + " p ON "
                        + " AND ".join(pairs) + " WHERE p.rowid=?", (rowid,)))
                changed |= before != len(removed[child])
    roots = runtime_selection(db)
    for table in result.names:
        result.keep[table] = {r[0] for r in db.execute("SELECT rowid FROM " + ident(table))} - removed[table]
        result.keep[table].update(roots.keep[table])
    semantic_closure(result)
    result.parent_closure()
    result.cancellation_fences()
    return result


def semantic_closure(selection):
    """Keep receipts explicitly named by another retained consumer across jobs.

    Status snapshots are observations, not roots for historical work graphs.
    """
    db = selection.db
    identities = {r[1]: r[0] for r in db.execute("SELECT rowid,id FROM calls")}
    scanned = set()
    sources = (("calls", ("input", "result")), ("occurrences", ("request",)),
               ("case_record_revisions", ("content",)), ("production_batches", ("request", "members", "proof")))
    while True:
        before = sum(map(len, selection.keep.values()))
        for table, fields in sources:
            if table not in selection.names:
                continue
            where = " WHERE tool<>'flow.status.v1'" if table == "calls" else ""
            for row in db.execute("SELECT rowid," + ",".join(map(ident, fields)) + " FROM " + ident(table) + where):
                key = table, row[0]
                if row[0] not in selection.keep[table] or key in scanned:
                    continue
                scanned.add(key)
                for raw in list(row)[1:]:
                    try:
                        pending = [json.loads(raw)] if raw else []
                    except (ValueError, TypeError):
                        continue
                    while pending:
                        value = pending.pop()
                        if isinstance(value, str) and value in identities:
                            selection.keep["calls"].add(identities[value])
                        elif isinstance(value, dict):
                            pending.extend(value.values())
                        elif isinstance(value, list):
                            pending.extend(value)
        # A retained exact receipt retains its original retry identity and ACL,
        # rather than merely its JSON result. Never select unrelated siblings.
        for table, field in (("receiver_attempts", "invocation"), ("call_lifetimes", "invocation"),
                             ("native_pins", "invocation"), ("handoffs", "invocation"),
                             ("connector_pins", "invocation")):
            if table in selection.names:
                for row in db.execute("SELECT child.rowid,c.rowid FROM " + ident(table)
                                      + " child JOIN calls c ON c.id=child." + ident(field)):
                    if row[1] in selection.keep["calls"]:
                        selection.keep[table].add(row[0])
        selection.parent_closure()
        if sum(map(len, selection.keep.values())) == before:
            break


def active_holds(db, flow, jobs, mode):
    holds = []
    if mode == "status":
        return holds
    args = tuple(sorted(jobs))
    clause = "1" if mode == "runtime" else "job IN (" + ",".join("?" for _ in args) + ")" if args else "0"
    params = () if mode == "runtime" else args
    settled = tuple(s for s in TERMINAL if s != "interrupted")
    terminal = ",".join("?" for _ in settled)
    for row in db.execute("SELECT id,tool,state FROM calls WHERE " + clause
            + " AND state NOT IN (" + terminal + ")", params + settled):
        holds.append({"consumer": row[0], "reason": "unfinished invocation: " + row[1] + ":" + row[2],
                      "release": "reconcile or explicitly cancel admitted work"})
    if "receiver_attempts" in tables(db):
        for row in db.execute("SELECT a.invocation FROM receiver_attempts a JOIN calls c ON c.id=a.invocation WHERE "
                + clause.replace("job", "c.job") + " AND a.outcome IS NULL", params):
            holds.append({"consumer": row[0], "reason": "receiver effect has no acknowledged outcome",
                          "release": "reconcile receiver target before retirement"})
    if flow is not None and "issues" in tables(flow):
        for row in flow.execute("SELECT id,job,state FROM issues"):
            if (mode == "runtime" or row[1] in jobs) and row[2] not in ("accepted", "eligible", "completed", "cancelled", "succeeded", "failed", "done"):
                # Core's cancellation record is authoritative; Flow can lag it.
                cancelled = "cancelled_jobs" in tables(db) and db.execute("SELECT 1 FROM cancelled_jobs WHERE job=?", (row[1],)).fetchone()
                if not cancelled:
                    holds.append({"consumer": row[0], "reason": "unfinished Flow issue: " + row[2],
                                  "release": "settle Flow or explicitly cancel its job"})
        if "originating_thread_outbox" in tables(flow):
            for row in flow.execute("SELECT packet,issue,job FROM originating_thread_outbox WHERE sent=0"):
                if mode == "runtime" or row[2] in jobs:
                    holds.append({"consumer": row[0], "reason": "owner callback delivery pending",
                                  "release": "settle or explicitly reconcile callback delivery"})
    return holds


def status_ids(db):
    names = tables(db)
    terminal = ",".join("?" for _ in TERMINAL)
    query = "SELECT id FROM calls WHERE tool='flow.status.v1' AND state IN (" + terminal + ") AND result IS NOT NULL"
    # A pending subscriber may still need the exact immutable snapshot. A completed
    # observation may be retired; an uncertain external write may never be rewritten.
    if {"deliveries", "packets"} <= names:
        query += " AND NOT EXISTS(SELECT 1 FROM packets p JOIN deliveries d ON d.packet=p.position WHERE p.cause=calls.id AND d.outcome IS NULL)"
    if "retired_observations" in names:
        query += " AND NOT EXISTS(SELECT 1 FROM retired_observations r WHERE r.invocation=calls.id)"
    if "receiver_attempts" in names:
        query += " AND EXISTS(SELECT 1 FROM receiver_attempts a WHERE a.invocation=calls.id AND a.outcome IS NOT NULL)"
    observations = {r[0] for r in db.execute(query, TERMINAL)}
    # A pinned legacy caller can consume its latest answer after maintenance.
    # Keep one exact response per lookup/owner until that caller advances.
    if "input" in columns(db, "calls"):
        latest = {}
        for row in db.execute("SELECT id,job,caller,input FROM calls WHERE tool='flow.status.v1' ORDER BY rowid"):
            latest[(row[1], row[2], encode(json.loads(row[3])))] = row[0]
        observations.difference_update(latest.values())
    return observations


def protect_referenced_observations(core, flow, selected, flow_selected, observations):
    """Explicit receipt references remain usable; snapshots are not evidence roots."""
    protected = set()
    def examine(raw):
        if not raw:
            return
        try:
            pending = [json.loads(raw)]
        except (ValueError, TypeError):
            return
        while pending:
            value = pending.pop()
            if isinstance(value, str) and value in observations:
                protected.add(value)
            elif isinstance(value, dict):
                pending.extend(value.values())
            elif isinstance(value, list):
                pending.extend(value)
    for row in core.execute("SELECT rowid,tool,input,result FROM calls WHERE tool<>'flow.status.v1'"):
        if row[0] in selected.keep["calls"]:
            examine(row[2])
            examine(row[3])
    for table, fields in (("production_batches", ("request", "proof", "members")),
                          ("occurrences", ("request",)), ("case_record_revisions", ("content",)),
                          ("grants", ("input",))):
        if table in tables(core):
            for row in core.execute("SELECT rowid," + ",".join(map(ident, fields)) + " FROM " + ident(table)):
                if row[0] in selected.keep[table]:
                    for raw in list(row)[1:]:
                        examine(raw)
    if flow and "steps" in tables(flow):
        for row in flow.execute("SELECT rowid,input,result FROM steps"):
            if row[0] in flow_selected.keep["steps"]:
                examine(row[1])
                examine(row[2])
    return observations - protected


def _flow_selection(db, core, mode, retired_jobs, retired_issues):
    result = Selection(db)
    result.all()
    if mode == "status":
        return result
    if "issues" in result.names:
        remove = {r[0] for r in db.execute("SELECT id,job FROM issues") if mode == "runtime" or r[1] in retired_jobs or r[0] in retired_issues}
        for table in result.names:
            cols = columns(db, table)
            owner = "id" if table == "issues" else "issue" if "issue" in cols else None
            if owner:
                result.keep[table] = {r[0] for r in db.execute("SELECT rowid," + ident(owner) + " FROM " + ident(table)) if r[1] not in remove}
    if "replies" in result.names:
        retained = {r[1] for r in core.db.execute("SELECT rowid,id FROM calls") if r[0] in core.keep["calls"]}
        result.keep["replies"] = {r[0] for r in db.execute("SELECT rowid,id FROM replies") if r[1] in retained}
    if "originating_thread_outbox" in result.names:
        retained_packets = {r[1] for r in db.execute("SELECT rowid,packet FROM originating_thread_outbox")
                            if r[0] in result.keep["originating_thread_outbox"]}
        for table in ("owner_delivery_status", "owner_delivery_receipts"):
            if table in result.names:
                result.keep[table] = {r[0] for r in db.execute("SELECT rowid,packet FROM " + ident(table)) if r[1] in retained_packets}
    return result


def _plan(core, flow, mode, jobs=(), issues=(), source=None):
    require(mode in ("status", "runtime", "lifecycle"), "unknown cleanup mode")
    unknown = tables(core) - RUNTIME - SELECTED - WORK
    require(not unknown, "unclassified Core tables: " + ", ".join(sorted(unknown)))
    if flow is not None:
        require(not tables(flow) - FLOW_TABLES, "unclassified Flow tables: " + ", ".join(sorted(tables(flow) - FLOW_TABLES)))
    retired_jobs, retired_issues, analysis = _eligible(core, flow, mode, jobs, issues)
    holds = active_holds(core, flow, retired_jobs, mode)
    if mode == "runtime":
        for job in analysis:
            holds.extend({"consumer": item["consumer"], "reason": item["reason"],
                          "release": item.get("release_event", "consumer reconciled")} for item in job.get("holds", []))
    if mode == "runtime":
        kept = runtime_selection(core)
    elif mode == "lifecycle":
        kept = lifecycle_selection(core, retired_jobs)
    else:
        kept = Selection(core)
        kept.all()
    observations = status_ids(core)
    flow_kept = _flow_selection(flow, kept, mode, retired_jobs, retired_issues) if flow else None
    observations = protect_referenced_observations(core, flow, kept, flow_kept, observations)
    removed_calls = core.execute("SELECT count(*) FROM calls").fetchone()[0] - len(kept.keep["calls"])
    inventory = {}
    for label, db, selection in (("core", core, kept), ("flow", flow, flow_kept)):
        if db is None:
            continue
        inventory[label] = {}
        for table in sorted(selection.names):
            count = db.execute("SELECT count(*) FROM " + ident(table)).fetchone()[0]
            inventory[label][table] = {"keep": len(selection.keep[table]), "remove": count-len(selection.keep[table])}
    # Length accounting targets only the growth source, without loading outcomes.
    sizes = {}
    for label, db, selection in (("core", core, kept), ("flow", flow, flow_kept)):
        if db is None:
            continue
        page = db.execute("PRAGMA page_size").fetchone()[0]
        total = page * db.execute("PRAGMA page_count").fetchone()[0]
        free = page * db.execute("PRAGMA freelist_count").fetchone()[0]
        reclaimable = 0
        mapping = (("calls", "result", "id"), ("receiver_attempts", "outcome", "invocation"), ("packets", "body", "cause")) if label == "core" else (("replies", "outcome", "id"),)
        for table, column, key in mapping:
            if table not in selection.names:
                continue
            for row in db.execute("SELECT " + ident(key) + ",length(CAST(" + ident(column) + " AS BLOB)) FROM " + ident(table)):
                if row[0] in observations:
                    reclaimable += max(0, (row[1] or 0)-512)
        sizes[label] = {"database_bytes": total, "freelist_bytes": free, "status_payload_bytes_reclaimable": reclaimable,
                       "candidate_upper_bound_bytes": max(page, total-free-reclaimable)+page*32}
    roots = {}
    for table in sorted((RUNTIME | SELECTED) & kept.names):
        # Digest rather than expose credential hashes or private connector specs.
        rows = [{k: r[k] for k in r.keys() if k != "rowid"} for r in core.execute("SELECT rowid,* FROM " + ident(table)) if r[0] in kept.keep[table]]
        rows.sort(key=encode)
        roots[table] = {"rows": len(rows), "sha256": digest(rows)}
    manifest = {"policy_version": POLICY_VERSION, "mode": mode, "core_schema": core.execute("PRAGMA user_version").fetchone()[0],
                "schema_sha256": {"core": digest(schema(core)), "flow": digest(schema(flow)) if flow else None},
                "source": source_reference(source), "retire_jobs": sorted(retired_jobs), "retire_issues": sorted(retired_issues),
                "holds": holds, "runtime_roots": roots, "tables": inventory, "sizes": sizes,
                "operational_jobs": sorted(operational_jobs(core)),
                "retire_status_observations": len(observations), "lifecycle": analysis,
                "retirement_provider_required": bool(observations or removed_calls),
                "retirement_provider_ready": core.execute("PRAGMA user_version").fetchone()[0] >= 48,
                "work_changes": bool(observations or any(row["remove"] for items in inventory.values() for row in items.values())),
                "replay": "retired observations return an explicit tombstone; exact original duplicate reports are digest-acknowledged",
                "recovery": {"source": ["Cargo.lock", "tools.json", "src/*.sql", "flow/enroll.py", "flow/roles", "host/launcher_bootstrap.py"],
                             "private": ["host.json", "service.token", "approval.key", "approval.pub", "runtime settings", "Flow enrollment/receiver credentials"],
                             "authority": "authenticated runtime records and owner-policy origin receipts; projection files grant no authority"}}
    return manifest, kept, flow_kept, observations


def preview(core_path, flow_path=None, *, mode="status", retire_jobs=(), retire_issues=(), source=None):
    from contextlib import ExitStack
    initial = {"core": {"path": str(Path(core_path).resolve()), "stamp": stamp(core_path)}}
    if flow_path:
        initial["flow"] = {"path": str(Path(flow_path).resolve()), "stamp": stamp(flow_path)}
    with ExitStack() as stack:
        core = stack.enter_context(readonly(core_path))
        flow = stack.enter_context(readonly(flow_path)) if flow_path else None
        result, _, _, _ = _plan(core, flow, mode, retire_jobs, retire_issues, source)
        for label, item in initial.items():
            require(stamp(item["path"]) == item["stamp"], label + " changed during preview; retry while idle")
        result["inputs"] = initial
        result["temporary_peak_additional_bytes"] = sum(v["candidate_upper_bound_bytes"] for v in result["sizes"].values())
        result["preview_sha256"] = digest(result)
        return result


def tombstone(invocation, original=None):
    result = {"retired": True, "reason": "status-observation-retired", "invocation": invocation, "policy_version": POLICY_VERSION}
    if isinstance(original, dict) and original.get("kind") == "batch":
        # The receipt ACL uses this original scope discriminator.
        result["kind"] = "batch"
    return result


def _clone(db, destination, selection, observations, label, now, outcome_digests):
    definitions = schema(db)
    out = sqlite3.connect(destination)
    retired = []
    try:
        out.execute("PRAGMA journal_mode=OFF")
        out.execute("PRAGMA synchronous=FULL")
        out.execute("PRAGMA foreign_keys=OFF")
        for row in definitions:
            if row["type"] == "table":
                out.execute(row["sql"])
        # Candidate construction is private/inactive and transactional. Add all
        # triggers only after copying, so immutable receipt/event triggers do not
        # manufacture packets or perform effects during reconstruction.
        for table in sorted(selection.names):
            cols = columns(db, table)
            query = "INSERT INTO " + ident(table) + "(" + ",".join(map(ident, cols)) + ") VALUES(" + ",".join("?" for _ in cols) + ")"
            for raw in db.execute("SELECT rowid,* FROM " + ident(table)):
                if raw[0] not in selection.keep[table]:
                    continue
                row = dict(raw)
                key = row.get("id") if table in ("calls", "replies") else row.get("invocation") if table == "receiver_attempts" else row.get("cause") if table == "packets" else None
                if key in observations:
                    if table == "calls" and row.get("tool") == "flow.status.v1":
                        row["result"] = encode(tombstone(key, json.loads(row["result"])))
                    elif table in ("receiver_attempts", "replies") and row.get("outcome") is not None:
                        original = json.loads(row["outcome"])
                        expected_attempt, expected_digest, semantic_digest = outcome_digests[key]
                        require(expected_attempt == row["attempt"], "Core/Flow receiver attempts disagree; reconcile before retiring")
                        require(label == "core" or digest(original) == semantic_digest,
                                "Core/Flow receiver outcomes disagree; reconcile before retiring")
                        retired.append((key, row["attempt"], expected_digest, now))
                        row["outcome"] = encode(tombstone(key, original))
                    elif table == "packets" and row.get("topic") == "result.flow.status.v1":
                        body = json.loads(row["body"])
                        body["result"] = tombstone(key, body.get("result"))
                        row["body"] = encode(body)
                out.execute(query, [row[c] for c in cols])
        retired_table, key = ("retired_observations", "invocation") if label == "core" else ("retired_replies", "id")
        out.execute("CREATE TABLE IF NOT EXISTS " + retired_table + "(" + key + " TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome_sha256 TEXT NOT NULL,retired_ms INTEGER NOT NULL)")
        out.executemany("INSERT OR IGNORE INTO " + retired_table + " VALUES(?,?,?,?)", retired)
        if label == "core":
            out.execute("""CREATE TABLE IF NOT EXISTS retired_call_identities(
                id TEXT PRIMARY KEY,tool TEXT NOT NULL,job TEXT,caller TEXT,
                input_sha256 TEXT NOT NULL,state TEXT NOT NULL,retired_ms INTEGER NOT NULL)""")
            cols = set(columns(db, "calls"))
            for raw in db.execute("SELECT rowid,* FROM calls"):
                if raw[0] in selection.keep["calls"]:
                    continue
                row = dict(raw)
                original = json.loads(row["input"]) if "input" in cols and row["input"] else None
                out.execute("INSERT OR IGNORE INTO retired_call_identities VALUES(?,?,?,?,?,?,?)",
                    (row["id"], row["tool"], row.get("job"), row.get("caller"), digest(original), row["state"], now))
            out.execute("CREATE TABLE IF NOT EXISTS retired_job_identities(id TEXT PRIMARY KEY,retired_ms INTEGER NOT NULL)")
        for row in definitions:
            if row["type"] != "table":
                out.execute(row["sql"])
        version = db.execute("PRAGMA user_version").fetchone()[0]
        out.execute("PRAGMA user_version=" + str(version))
        out.commit()
        require(out.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "candidate failed integrity check")
        violations = list(out.execute("PRAGMA foreign_key_check"))
        require(not violations, "candidate foreign key failure: " + repr(violations[:5]))
    finally:
        out.close()
    destination.chmod(0o600)


def build(core_path, flow_path, destination, *, expected_preview, mode="status", retire_jobs=(), retire_issues=(), source=None):
    from contextlib import ExitStack
    destination = Path(destination)
    require(not destination.exists(), "candidate destination already exists")
    before = preview(core_path, flow_path, mode=mode, retire_jobs=retire_jobs, retire_issues=retire_issues, source=source)
    require(before["preview_sha256"] == expected_preview, "source, schema or holds changed; preview again")
    require(not before["holds"], "retirement has unresolved consumer/effect holds")
    require(not before["retirement_provider_required"] or before["retirement_provider_ready"],
            "deploy schema48 retired-replay providers before retiring any data")
    require(shutil.disk_usage(destination.parent).free >= before["temporary_peak_additional_bytes"], "insufficient free space for compact candidate")
    destination.mkdir(mode=0o700)
    try:
        with ExitStack() as stack:
            core = stack.enter_context(readonly(core_path))
            flow = stack.enter_context(readonly(flow_path)) if flow_path else None
            planned, selected, flow_selected, observations = _plan(core, flow, mode, retire_jobs, retire_issues, source)
            require(planned == {k: before[k] for k in planned}, "source, schema or holds changed during candidate build")
            now = int(time.time()*1000)
            outcome_digests = {r[0]: (r[1], hashlib.sha256(r[2].encode()).hexdigest(), digest(json.loads(r[2]))) for r in core.execute(
                "SELECT invocation,attempt,outcome FROM receiver_attempts WHERE outcome IS NOT NULL") if r[0] in observations}
            _clone(core, destination/"coordination.sqlite", selected, observations, "core", now, outcome_digests)
            with sqlite3.connect(destination/"coordination.sqlite") as out:
                out.executemany("INSERT OR IGNORE INTO retired_job_identities VALUES(?,?)", [(job, now) for job in planned["retire_jobs"]])
            if flow:
                _clone(flow, destination/"flow.sqlite", flow_selected, observations, "flow", now, outcome_digests)
        for label, item in before["inputs"].items():
            require(stamp(item["path"]) == item["stamp"], label + " changed during build; no candidate published")
        receipt = {"version": 1, "preview": before, "created_ms": now, "candidates": {}}
        for label, name in (("core", "coordination.sqlite"), ("flow", "flow.sqlite")):
            path = destination/name
            if path.exists():
                receipt["candidates"][label] = {"name": name, "sha256": file_digest(path), "bytes": path.stat().st_size}
        receipt["candidate_sha256"] = digest(receipt)
        (destination/"retirement.json").write_text(encode(receipt)+"\n")
        (destination/"retirement.json").chmod(0o600)
        return receipt
    except BaseException:
        shutil.rmtree(destination)
        raise


def validate(destination):
    destination = Path(destination)
    receipt = json.loads((destination/"retirement.json").read_text())
    claimed = receipt.pop("candidate_sha256")
    require(digest(receipt) == claimed, "retirement receipt changed")
    receipt["candidate_sha256"] = claimed
    for label, item in receipt["candidates"].items():
        require(item["name"] in ("coordination.sqlite", "flow.sqlite"), "unsafe candidate name")
        path = destination/item["name"]
        require(file_digest(path) == item["sha256"], label + " candidate differs from receipt")
        require(not Path(str(path)+"-wal").exists(), "candidate has a WAL; stop its validation instance first")
        with readonly(path) as db:
            require(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", label + " integrity failed")
            require(not list(db.execute("PRAGMA foreign_key_check")), label + " foreign keys failed")
            for table, count in receipt["preview"]["tables"][label].items():
                if table in ("retired_observations", "retired_replies", "retired_call_identities", "retired_job_identities"):
                    continue
                require(db.execute("SELECT count(*) FROM " + ident(table)).fetchone()[0] == count["keep"], label + ":" + table + " count differs")
            if label == "core":
                require(db.execute("PRAGMA user_version").fetchone()[0] == receipt["preview"]["core_schema"], "candidate schema differs")
                for table, expected in receipt["preview"]["runtime_roots"].items():
                    rows = [dict(r) for r in db.execute("SELECT * FROM " + ident(table))]
                    rows.sort(key=encode)
                    if table not in ("retired_call_identities", "retired_job_identities"):
                        require(len(rows) == expected["rows"] and digest(rows) == expected["sha256"], "runtime root authority changed: " + table)
    return {"candidate_sha256": claimed, "integrity": "ok", "foreign_keys": "ok", "runtime_counts": "ok",
            "installed_acceptance": "pending maintenance health/restart and callback checks"}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("core", type=Path, nargs="?")
    cli.add_argument("--flow", type=Path)
    cli.add_argument("--mode", choices=("status", "runtime", "lifecycle"), default="status")
    cli.add_argument("--retire-job", action="append", default=[])
    cli.add_argument("--retire-issue", action="append", default=[])
    cli.add_argument("--source", type=Path)
    cli.add_argument("--build", type=Path)
    cli.add_argument("--expected-preview")
    cli.add_argument("--validate", type=Path)
    args = cli.parse_args()
    os.umask(0o077)
    if args.validate:
        result = validate(args.validate)
    else:
        require(args.core is not None, "Core database is required")
        options = dict(mode=args.mode, retire_jobs=args.retire_job, retire_issues=args.retire_issue, source=args.source)
        if args.build:
            require(args.expected_preview, "building requires the exact preview SHA-256")
            result = build(args.core, args.flow, args.build, expected_preview=args.expected_preview, **options)
        else:
            result = preview(args.core, args.flow, **options)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, sqlite3.Error, subprocess.SubprocessError) as error:
        print("runtime data: " + str(error), file=sys.stderr)
        sys.exit(1)
