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

# Owner-local adapters live with their datasets. Only orchestration imports both.
if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

POLICY_VERSION = 2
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
# Project log outbox (including unexported events) is independent of job lifetime.
RUNTIME.add("mediator_log_events")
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
    # Private operational state is never a source input, including in a clean
    # fixture checkout that has not installed the standard .ascin ignore rule.
    changes = [line for line in dirty.splitlines() if not line.startswith("?? .ascin/")]
    return {"revision": result.stdout.strip(), "dirty": bool(changes)}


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
                    # Scan each relationship once. Per-parent lookups become
                    # quadratic when a child foreign-key column has no index.
                    for row in self.db.execute("SELECT c.rowid,p.rowid FROM " + ident(child)
                            + " c JOIN " + ident(parent) + " p ON " + " AND ".join(pairs)):
                        if row[0] in self.keep[child]:
                            self.keep[parent].add(row[1])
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
    # Membership and independent validation are child ledgers of a selected
    # reusable publication. Preserve those exact proofs, not sibling case work.
    changed = True
    while changed:
        before = sum(map(len, select.keep.values()))
        for child, parent, column in (("composition_members", "compositions", "composition"),
                ("tool_revision_validations", "tool_revisions", "revision"),
                ("tool_set_validations", "tool_sets", "tool_set"),
                ("composition_validations", "compositions", "composition")):
            if {child, parent} <= select.names:
                for row in db.execute("SELECT c.rowid,p.rowid FROM " + ident(child) + " c JOIN " + ident(parent) + " p ON p.id=c." + ident(column)):
                    if row[1] in select.keep[parent]:
                        select.keep[child].add(row[0])
        select.parent_closure()
        changed = sum(map(len, select.keep.values())) != before
    select.cancellation_fences()
    return select


def _eligible(db, flow, mode, jobs, issues):
    from data_lifecycle import analyze
    analysis = analyze(db, flow)
    cancelled = {r[0] for r in db.execute("SELECT job FROM cancelled_jobs")} if "cancelled_jobs" in tables(db) else set()
    cancelled -= operational_jobs(db)
    # Acceptance/completion is never cancellation. Status snapshots, immutable
    # receipts and history for every noncancelled job remain exactly available.
    eligible = cancelled if mode == "status" else {
        r["job"] for r in analysis["jobs"] if r["job"] in cancelled and not r.get("holds")}
    requested = set(jobs) if jobs else eligible
    require(requested <= cancelled, "job data can retire only after explicit cancellation")
    require(requested <= eligible, "cancelled jobs have not cleared effect/consumer holds")
    allowed_issues = {i for r in analysis["jobs"] if r["job"] in requested for i in r.get("issues", [])}
    require(not issues or set(issues) <= allowed_issues, "requested issues do not belong to eligible cancelled jobs")
    require(not issues or set(issues) == allowed_issues,
            "job-scoped cancellation retirement must include every owned issue")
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
    if "grant_requests" in result.names:
        for row in db.execute("SELECT rowid,spec FROM grant_requests"):
            if json.loads(row[1]).get("job") in retire_jobs:
                removed["grant_requests"].add(row[0])
    # Closed membership is historical data of the retiring case, even when
    # its former draft is still owned by another job. Keeping that stale FK
    # would resurrect the canceled case during parent closure. Live consumers
    # remain protected by _eligible and by exact retained batch references.
    retiring_issues = {row[0] for row in db.execute("SELECT id FROM calls WHERE job IN ("
        + ",".join("?" for _ in retire_jobs) + ")", tuple(sorted(retire_jobs)))} if retire_jobs else set()
    for table in ("batch_placements", "batch_deferrals", "batch_member_manifests"):
        if table not in result.names:
            continue
        predicate = " WHERE removed_revision IS NOT NULL" if table == "batch_placements" else ""
        for row in db.execute("SELECT rowid,issue FROM " + ident(table) + predicate):
            if row[1] in retiring_issues:
                removed[table].add(row[0])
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
                # A shared child with its own noncancelled owner is retained; its
                # parents then remain as exact consumer provenance.
                owner_guard = ""
                owner_args = ()
                if "job" in columns(db, child):
                    owner_guard = " AND c.job IN (" + ",".join("?" for _ in retire_jobs) + ")" if retire_jobs else " AND 0"
                    owner_args = tuple(sorted(retire_jobs))
                before = len(removed[child])
                for row in db.execute("SELECT c.rowid,p.rowid FROM " + ident(child)
                        + " c JOIN " + ident(parent) + " p ON " + " AND ".join(pairs)
                        + " WHERE 1" + owner_guard, owner_args):
                    if row[1] in removed[parent]:
                        removed[child].add(row[0])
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
    clause = "job IN (" + ",".join("?" for _ in args) + ")" if args else "0"
    params = args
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
            if row[1] in jobs and row[2] not in ("accepted", "eligible", "completed", "cancelled", "succeeded", "failed", "done"):
                # Core's cancellation record is authoritative; Flow can lag it.
                cancelled = "cancelled_jobs" in tables(db) and db.execute("SELECT 1 FROM cancelled_jobs WHERE job=?", (row[1],)).fetchone()
                if not cancelled:
                    holds.append({"consumer": row[0], "reason": "unfinished Flow issue: " + row[2],
                                  "release": "settle Flow or explicitly cancel its job"})
    return holds


def status_ids(db, cancelled_jobs):
    names = tables(db)
    terminal = ",".join("?" for _ in TERMINAL)
    query = "SELECT id FROM calls WHERE tool='flow.status.v1' AND state IN (" + terminal + ") AND result IS NOT NULL"
    query += " AND job IN (" + ",".join("?" for _ in cancelled_jobs) + ")" if cancelled_jobs else " AND 0"
    # A pending subscriber may still need the exact immutable snapshot. A completed
    # observation may be retired; an uncertain external write may never be rewritten.
    if {"deliveries", "packets"} <= names:
        query += " AND NOT EXISTS(SELECT 1 FROM packets p JOIN deliveries d ON d.packet=p.position WHERE p.cause=calls.id AND d.outcome IS NULL)"
    if "retired_observations" in names:
        query += " AND NOT EXISTS(SELECT 1 FROM retired_observations r WHERE r.invocation=calls.id)"
    if "receiver_attempts" in names:
        query += " AND EXISTS(SELECT 1 FROM receiver_attempts a WHERE a.invocation=calls.id AND a.outcome IS NOT NULL)"
    observations = {r[0] for r in db.execute(query, TERMINAL+tuple(sorted(cancelled_jobs)))}
    if not observations:
        return observations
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
    if not observations:
        return observations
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
    if flow:
        for raw in flow_adapter_type().reference_payloads(flow, flow_selected):
            examine(raw)
    return observations - protected


def _flow_selection(db, core, mode, retired_jobs, retired_issues):
    FlowRetirementAdapter = flow_adapter_type()
    retired_invocations = {r[1] for r in core.db.execute("SELECT rowid,id FROM calls") if r[0] not in core.keep["calls"]}
    return FlowRetirementAdapter.plan(db, mode=mode, cancelled_jobs=retired_jobs,
        retained_invocations={"retired": retired_invocations}, observations=set()).selection


def flow_adapter_type():
    # Tests have a historical flow.py entry point, so a namespace-package import
    # can select the unrelated script. Load the owning Flow utility explicitly.
    import importlib.util
    name = "ascin_flow_data_retirement"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parents[1]/"flow/data_retirement.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name].FlowRetirementAdapter


def _plan(core, flow, mode, jobs=(), issues=(), source=None):
    require(mode in ("status", "runtime", "lifecycle"), "unknown cleanup mode")
    unknown = tables(core) - RUNTIME - SELECTED - WORK
    require(not unknown, "unclassified Core tables: " + ", ".join(sorted(unknown)))
    retired_jobs, retired_issues, analysis = _eligible(core, flow, mode, jobs, issues)
    holds = active_holds(core, flow, retired_jobs, mode)
    if flow and mode != "status":
        holds.extend(flow_adapter_type().holds(flow, retired_jobs))
    if mode in ("runtime", "lifecycle"):
        kept = lifecycle_selection(core, retired_jobs)
    else:
        kept = Selection(core)
        kept.all()
    observations = status_ids(core, retired_jobs)
    flow_kept = _flow_selection(flow, kept, mode, retired_jobs, retired_issues) if flow else None
    observations = protect_referenced_observations(core, flow, kept, flow_kept, observations)
    removed_calls = core.execute("SELECT count(*) FROM calls").fetchone()[0] - len(kept.keep["calls"])
    prior_fences = {r[0] for r in core.execute("SELECT id FROM retired_job_identities")} if "retired_job_identities" in tables(core) else set()
    new_fences = retired_jobs - prior_fences
    inventory = {}
    for label, db, selection in (("core", core, kept), ("flow", flow, flow_kept)):
        if db is None:
            continue
        inventory[label] = {}
        for table in sorted(selection.names):
            count = db.execute("SELECT count(*) FROM " + ident(table)).fetchone()[0]
            inventory[label][table] = {"keep": len(selection.keep[table]), "remove": count-len(selection.keep[table])}
    if flow:
        # Flow creates these compact guards after copying the retained rows.
        # Validate their predicted additions even on the first retirement, when
        # the source does not yet contain the guard table.
        inventory["flow"]["flow_retired_notices"] = flow_adapter_type().notice_guard_counts(flow, flow_kept)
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
        for table, column, key in mapping if observations else ():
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
                "cancellation_only": True,
                "retained_noncancelled_jobs": sorted({r[0] for r in core.execute("SELECT id FROM jobs")}
                    - {r[0] for r in core.execute("SELECT job FROM cancelled_jobs")} - operational_jobs(core)),
                "retire_status_observations": len(observations), "lifecycle": analysis,
                "retirement_provider_required": bool(observations or removed_calls or new_fences),
                "retirement_provider_ready": core.execute("PRAGMA user_version").fetchone()[0] >= 48,
                "work_changes": bool(observations or new_fences or any(row["remove"] for items in inventory.values() for row in items.values())),
                "replay": "retired observations return an explicit tombstone; exact original duplicate reports are digest-acknowledged",
                "recovery": {"source": ["Cargo.lock", "tools.json", "src/*.sql", "flow/enroll.py", "flow/roles", "host/launcher_bootstrap.py"],
                             "private": ["host.json", "service.token", "approval.key", "approval.pub", "runtime settings", "Flow enrollment/receiver credentials"],
                             "authority": "authenticated runtime records and owner-policy origin receipts; projection files grant no authority"}}
    return manifest, kept, flow_kept, observations


def backup_root_for(core_path, source=None, backup_root=None):
    return Path(backup_root).resolve() if backup_root else (Path(source).resolve()/".ascin/job-backups" if source else Path(core_path).resolve().parent/"job-backups")


def preview(core_path, flow_path=None, *, mode="status", retire_jobs=(), retire_issues=(), source=None, backup_root=None):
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
        result["backup"] = {"required_before_candidate": result["work_changes"],
            "root": str(backup_root_for(core_path, source, backup_root)), "format": "private gzip JSONL with exact typed SQL rows",
            "verification": "compressed SHA256, decompressed SHA256/counts and exact source row round trip",
            "retention": "preserve; never automatically remove", "coverage": ["sqlite:"+name for name in result["tables"]]}
        result["preview_sha256"] = digest(result)
        return result


def tombstone(invocation, original=None):
    result = {"retired": True, "reason": "status-observation-retired", "invocation": invocation, "policy_version": POLICY_VERSION}
    if isinstance(original, dict) and original.get("kind") == "batch":
        # The receipt ACL uses this original scope discriminator.
        result["kind"] = "batch"
    return result


def _clone(adapter, destination, now, outcome_digests, retired_jobs):
    db, selection = adapter.db, adapter.selection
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
                row, retired_row = adapter.rewrite(table, dict(raw), outcome_digests, now)
                if retired_row is not None:
                    retired.append(retired_row)
                out.execute(query, [row[c] for c in cols])
        adapter.finish_candidate(out, retired, now, retired_jobs)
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


def build(core_path, flow_path, destination, *, expected_preview, mode="status", retire_jobs=(), retire_issues=(), source=None, backup_root=None, reserve_bytes=0):
    from contextlib import ExitStack
    from core_retirement import CoreRetirementAdapter
    FlowRetirementAdapter = flow_adapter_type()
    from retirement_archive import backup_directory, export_dataset, verify_bundle
    from host_journal import durable_json
    destination = Path(destination)
    require(type(reserve_bytes) is int and reserve_bytes >= 0, "free-space reserve must be a nonnegative byte count")
    require(not destination.exists(), "candidate destination already exists")
    archive_root = backup_root_for(core_path, source, backup_root)
    require(not destination.resolve().is_relative_to(archive_root) and not archive_root.is_relative_to(destination.resolve()),
            "candidate and retained job-backup directories must be separate")
    before = preview(core_path, flow_path, mode=mode, retire_jobs=retire_jobs, retire_issues=retire_issues, source=source, backup_root=backup_root)
    require(before["preview_sha256"] == expected_preview, "source, schema or holds changed; preview again")
    require(not before["holds"], "retirement has unresolved consumer/effect holds")
    require(not before["retirement_provider_required"] or before["retirement_provider_ready"],
            "deploy schema48 retired-replay providers before retiring any data")
    require(shutil.disk_usage(destination.parent).free >= before["temporary_peak_additional_bytes"]+reserve_bytes, "insufficient free space for compact candidate and configured reserve")
    created = False
    try:
        with ExitStack() as stack:
            core = stack.enter_context(readonly(core_path))
            flow = stack.enter_context(readonly(flow_path)) if flow_path else None
            planned, selected, flow_selected, observations = _plan(core, flow, mode, retire_jobs, retire_issues, source)
            require(planned == {k: before[k] for k in planned}, "source, schema or holds changed during candidate build")
            now = int(time.time()*1000)
            adapters = [CoreRetirementAdapter(core, selected, observations)]
            if flow:
                adapters.append(FlowRetirementAdapter(flow, flow_selected, observations))
            directory = backup_directory(archive_root, before["preview_sha256"], reserve_bytes=reserve_bytes)
            reserve = reserve_bytes+(before["temporary_peak_additional_bytes"] if directory.stat().st_dev == destination.parent.stat().st_dev else 0)
            backups = {"version": 1, "policy_version": POLICY_VERSION, "preview_sha256": before["preview_sha256"],
                "jobs": before["retire_jobs"], "coverage": ["sqlite:"+adapter.label for adapter in adapters],
                "verified": False, "datasets": {}}
            durable_json(directory/"backup.json", backups)
            cancellation_proofs = {row["job"]: digest(dict(row)) for row in core.execute("SELECT * FROM cancelled_jobs")
                                   if row["job"] in before["retire_jobs"]}
            for adapter in adapters:
                descriptor = export_dataset(adapter, directory,
                    preview_sha256=before["preview_sha256"], jobs=before["retire_jobs"],
                    reserve_bytes=reserve)
                backups["datasets"][adapter.label] = descriptor
                adapter.bind_backup(descriptor, cancellation_proofs)
                durable_json(directory/"backup.json", backups)
            backups["verified"] = True
            verify_bundle(backups, expected_preview=before["preview_sha256"])
            durable_json(directory/"backup.json", backups)
            require(shutil.disk_usage(destination.parent).free >= before["temporary_peak_additional_bytes"]+reserve_bytes,
                    "insufficient free space for compact candidate and configured reserve after verified backup")
            # No candidate file can exist until every owning dataset has exported
            # and independently round-tripped every original row it will remove.
            destination.mkdir(mode=0o700)
            created = True
            outcome_digests = {r[0]: (r[1], hashlib.sha256(r[2].encode()).hexdigest(), digest(json.loads(r[2]))) for r in core.execute(
                "SELECT invocation,attempt,outcome FROM receiver_attempts WHERE outcome IS NOT NULL") if r[0] in observations}
            for adapter in adapters:
                _clone(adapter, destination/("coordination.sqlite" if adapter.label == "core" else "flow.sqlite"),
                       now, outcome_digests, planned["retire_jobs"])
            require(shutil.disk_usage(destination.parent).free >= reserve_bytes,
                    "compact candidate exceeded the configured free-space reserve")
        for label, item in before["inputs"].items():
            require(stamp(item["path"]) == item["stamp"], label + " changed during build; no candidate published")
        receipt = {"version": 1, "preview": before, "created_ms": now, "candidates": {}, "backup": backups,
                   "reserved_free_bytes": reserve_bytes}
        for label, name in (("core", "coordination.sqlite"), ("flow", "flow.sqlite")):
            path = destination/name
            if path.exists():
                receipt["candidates"][label] = {"name": name, "sha256": file_digest(path), "bytes": path.stat().st_size}
        receipt["candidate_sha256"] = digest(receipt)
        durable_json(destination/"retirement.json", receipt)
        return receipt
    except BaseException:
        if created:
            shutil.rmtree(destination)
        raise


def validate(destination):
    from retirement_archive import verify_bundle
    destination = Path(destination)
    receipt = json.loads((destination/"retirement.json").read_text())
    claimed = receipt.pop("candidate_sha256")
    require(digest(receipt) == claimed, "retirement receipt changed")
    receipt["candidate_sha256"] = claimed
    require(receipt["preview"].get("policy_version") == POLICY_VERSION and receipt["preview"].get("cancellation_only") is True,
            "candidate predates the cancellation-only backup policy")
    verify_bundle(receipt["backup"], expected_preview=receipt["preview"]["preview_sha256"])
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
                require(db.execute("SELECT count(*) FROM " + ident(table)).fetchone()[0] == count["keep"]+count.get("add", 0), label + ":" + table + " count differs")
            if label == "core":
                require(db.execute("PRAGMA user_version").fetchone()[0] == receipt["preview"]["core_schema"], "candidate schema differs")
                for table, expected in receipt["preview"]["runtime_roots"].items():
                    rows = [dict(r) for r in db.execute("SELECT * FROM " + ident(table))]
                    rows.sort(key=encode)
                    if table not in ("retired_call_identities", "retired_job_identities"):
                        require(len(rows) == expected["rows"] and digest(rows) == expected["sha256"], "runtime root authority changed: " + table)
    return {"candidate_sha256": claimed, "integrity": "ok", "foreign_keys": "ok", "runtime_counts": "ok", "backup_verified": True,
            "installed_acceptance": "pending maintenance health/restart and callback checks"}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("core", type=Path, nargs="?")
    cli.add_argument("--flow", type=Path)
    cli.add_argument("--mode", choices=("status", "runtime", "lifecycle"), default="status")
    cli.add_argument("--retire-job", action="append", default=[])
    cli.add_argument("--retire-issue", action="append", default=[])
    cli.add_argument("--source", type=Path)
    cli.add_argument("--backup-root", type=Path)
    cli.add_argument("--reserve-bytes", type=int, default=0)
    cli.add_argument("--build", type=Path)
    cli.add_argument("--expected-preview")
    cli.add_argument("--validate", type=Path)
    args = cli.parse_args()
    os.umask(0o077)
    if args.validate:
        result = validate(args.validate)
    else:
        require(args.core is not None, "Core database is required")
        options = dict(mode=args.mode, retire_jobs=args.retire_job, retire_issues=args.retire_issue, source=args.source, backup_root=args.backup_root)
        if args.build:
            require(args.expected_preview, "building requires the exact preview SHA-256")
            result = build(args.core, args.flow, args.build, expected_preview=args.expected_preview, reserve_bytes=args.reserve_bytes, **options)
        else:
            result = preview(args.core, args.flow, **options)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, sqlite3.Error, subprocess.SubprocessError) as error:
        print("runtime data: " + str(error), file=sys.stderr)
        sys.exit(1)
