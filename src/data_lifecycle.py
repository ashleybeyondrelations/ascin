"""Resolve retirement checkpoints and concrete consumers without loading receipt bodies.

Used by runtime_data's offline builder. The same analysis is repeated immediately
before installation, so a preview never authorizes deleting a newly held case.
"""
import json


SETTLED = ("succeeded", "failed", "cancelled", "expired")
POLICY_VERSION = 2
BATCH_SETTLED = ("accepted", "recovered", "rejected")


def rows(db, table, columns="*"):
    if db is None or not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
        return []
    cursor = db.execute(f'SELECT {columns} FROM "{table}"')
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor]


def decode(value, default):
    return json.loads(value) if value else default


def exists(db, table):
    return db is not None and db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def batch_effect_pending(batch, request, proof):
    """Match Core's explicit and pre-upgrade cancellation reservations."""
    if (batch["stage"] == "cancelled-publication"
            or (proof.get("cancelled_publication") or {}).get("held")
            or (proof.get("cancelled_preparation") or {}).get("held")):
        return True
    if batch["stage"] != "rejected" or batch.get("detail") != "selected issue cancelled before production dispatch":
        return False
    if (proof.get("cancelled_publication") is None and isinstance(request.get("expected_main"), str)
            and (isinstance((proof.get("publish") or {}).get("id"), str)
                 or isinstance((proof.get("accept_combined") or {}).get("report"), str))):
        return True
    prepare = proof.get("prepare") or {}
    return (proof.get("cancelled_preparation") is None
            and isinstance(prepare.get("id"), str) and prepare.get("state") is None)


def analyze(core, flow=None):
    jobs = {row["id"]: {"job": row["id"], "issues": [], "checkpoint": None,
                         "retire": False, "explicit_cancel": False, "cache_cleanup": False,
                         "resource_cleanup": False, "backup_required": True, "holds": []}
            for row in rows(core, "jobs", "id")}
    calls = {row["id"]: row for row in rows(core, "calls", "id,job,state,tool")}
    owners = {identifier: {call["job"]} for identifier, call in calls.items()}
    edges = [(row["id"], row["issue"]) for row in rows(core, "occurrences", "id,issue")]
    edges.extend((row["invocation"], row["assignment"]) for row in rows(core, "assignment_calls", "invocation,assignment"))
    # Role work jobs and utility calls remain consumers of their originating
    # canceled case until their own effects settle. Cancellation never forges a
    # successful/terminal state for these descendants.
    scoped_jobs = {}
    for child, _ in edges:
        if child in calls and calls[child]["tool"] == "agent.provision.v1":
            scoped_jobs.setdefault(calls[child]["job"], set()).add(child)
    edges.extend((identifier, parent) for identifier, call in calls.items() for parent in scoped_jobs.get(call["job"], ()))
    changed = True
    while changed:
        changed = False
        for child, parent in edges:
            if child in owners and parent in owners:
                before = len(owners[child])
                owners[child].update(owners[parent])
                changed |= len(owners[child]) != before
    cancelled = {row["job"] for row in rows(core, "cancelled_jobs", "job")}
    eligible = {row["issue"] for row in rows(core, "production_eligibility", "issue")}
    issues = rows(flow, "issues", "id,job,state")
    for issue in issues:
        if issue["job"] in jobs:
            jobs[issue["job"]]["issues"].append(issue["id"])
    for issue in eligible:
        if issue in calls and calls[issue]["job"] in jobs:
            entry = jobs[calls[issue]["job"]]
            if issue not in entry["issues"]:
                entry["issues"].append(issue)

    def hold(job, consumer, reason, release_event):
        if job in jobs:
            record = {"consumer": consumer, "reason": reason, "release_event": release_event}
            if record not in jobs[job]["holds"]:
                jobs[job]["holds"].append(record)

    # Interrupted/unknown effects are deliberately outside SETTLED. A failed
    # worker can also carry an explicitly uncertain provider turn.
    for call in calls.values():
        if call["state"] not in SETTLED:
            for owner in owners[call["id"]]:
                hold(owner, call["id"], "invocation is unsettled", "invocation reconciled")
    for assignment in rows(core, "assignments", "invocation,settings"):
        settings = decode(assignment["settings"], {})
        worker = settings.get("worker", {})
        if worker.get("reconcile") or worker.get("outcome", {}).get("kind") in ("unknown", "disconnected"):
            call = calls.get(assignment["invocation"], {})
            for owner in owners.get(assignment["invocation"], {call.get("job")}):
                hold(owner, assignment["invocation"], "provider turn needs reconciliation", "turn settled and fenced")
    for wait in rows(core, "invocation_waits", "id,job,state"):
        if wait["state"] in ("held", "released"):
            hold(wait["job"], wait["id"], "continuation is pending", "continuation settled or canceled")
    if exists(core, "deliveries") and exists(core, "packets"):
        for job, packet in core.execute("""SELECT p.job,p.id FROM deliveries d
                JOIN packets p ON p.position=d.packet WHERE d.outcome IS NULL"""):
            hold(job, packet, "packet delivery is pending", "delivery reconciled")
    for schedule in rows(core, "schedules", "id,job,active"):
        if schedule["active"] and schedule["job"] not in cancelled:
            hold(schedule["job"], schedule["id"], "scheduled work remains enabled", "schedule disabled")
    issue_jobs = {issue["id"]: issue["job"] for issue in issues}
    for notice in rows(flow, "originating_thread_outbox"):
        owner = issue_jobs.get(notice.get("issue"), notice["job"])
        if not notice["sent"] and owner not in cancelled:
            hold(owner, notice["packet"], "owner notice is pending", "notice delivered or explicitly retired")

    batch_results = []
    delivered = set()
    active_batches = set()
    for batch in rows(core, "production_batches"):
        request = decode(batch["request"], {})
        proof = decode(batch["proof"], {})
        effect_pending = batch_effect_pending(batch, request, proof)
        # The resolution endpoint consumes this live record after recovery.
        # A backup cannot stand in for an unresolved operator decision.
        # This accounting hold does not keep reproducible caches; actual
        # installed/rollback artifact protection belongs to storage consumers.
        source_pending = batch["stage"] == "recovered" and any(
            delta.get("status") == "unresolved"
            for delta in ((proof.get("source_disposition") or {}).get("deltas") or {}).values())
        members = decode(batch["members"], [])
        if isinstance(members, dict):
            members = list(members.values())
        batch_job = request.get("batch_job")
        closed = batch_job in cancelled
        accepted = batch["stage"] == "accepted"
        checkpoint = "batch-canceled" if closed else "batch-delivered" if accepted else None
        test_done = batch["stage"] in ("publication-readiness", "publish", "promote", "production-runtime",
                                       "observe", "accepting", "cleanup", "accepted", "recovered")
        member_jobs = set()
        for member in members:
            issue = member.get("issue")
            job = member.get("job") or calls.get(issue, {}).get("job")
            if job not in jobs:
                continue
            member_jobs.add(job)
            if effect_pending:
                hold(job, batch["id"], "batch effect needs reconciliation", "original batch effect reconciled")
            if accepted or closed:
                delivered.add(job)
            else:
                hold(job, batch["id"], "frozen batch still consumes member inputs", "batch delivered or canceled")
        if batch_job in jobs:
            if effect_pending:
                hold(batch_job, batch["id"], "batch effect needs reconciliation", "original batch effect reconciled")
            if source_pending:
                hold(batch_job, batch["id"], "published source disposition is unresolved", "source deltas explicitly resolved")
            jobs[batch_job]["checkpoint"] = checkpoint or ("batch-test-accepted" if test_done else None)
            jobs[batch_job]["cache_cleanup"] = test_done or closed
            if accepted or closed:
                delivered.add(batch_job)
            else:
                hold(batch_job, batch["id"], "batch delivery is outstanding", "batch delivered or canceled")
        if not checkpoint or effect_pending:
            active_batches.add(batch["id"])
        batch_results.append({"batch": batch["id"], "job": batch_job, "checkpoint": checkpoint,
                              "explicit_cancel": closed, "cache_cleanup": (test_done or closed) and not effect_pending,
                              "resource_cleanup": False, "members": sorted(member_jobs)})

    # A placement in an open draft remains a real consumer even if another
    # batch containing that member was canceled.
    drafts = {row["job"]: row for row in rows(core, "batch_drafts", "job,attempt")}
    for placement in rows(core, "batch_placements", "issue,job,removed_revision"):
        if placement["removed_revision"] is not None or placement["job"] in cancelled:
            continue
        draft = drafts.get(placement["job"], {})
        if draft.get("attempt") and draft["attempt"] not in active_batches:
            continue
        member_job = calls.get(placement["issue"], {}).get("job")
        hold(member_job, placement["job"], "open batch draft consumes reviewed inputs", "placement removed or batch settled")

    for job, entry in jobs.items():
        individual = any(calls.get(issue, {}).get("job") == job for issue in eligible)
        entry["explicit_cancel"] = job in cancelled
        if job in cancelled:
            entry["checkpoint"] = "case-canceled"
            entry["cache_cleanup"] = True
        elif job in delivered:
            entry["checkpoint"] = "batch-delivered-or-batch-canceled"
            entry["cache_cleanup"] = True
        elif individual:
            entry["checkpoint"] = "individual-test-accepted"
            entry["cache_cleanup"] = True
            hold(job, "pending-batcher", "reviewed source and tests await batch consumption", "batch delivered or case canceled")
        # A source job can host a utility child as well as an accepted case.
        for issue in issues:
            if issue["job"] == job and issue["state"] in ("running", "waiting", "blocked") and job not in cancelled:
                hold(job, issue["id"], "Flow case remains open", "case settled or explicitly canceled")
        # Acceptance records retain their human meaning and remain in the DB.
        # Canceling a batch releases its holds; it never cancels its members.
        entry["retire"] = entry["explicit_cancel"] and not entry["holds"]
        active_reasons = {"invocation is unsettled", "provider turn needs reconciliation",
                          "continuation is pending", "Flow case remains open", "scheduled work remains enabled",
                          "batch effect needs reconciliation"}
        entry["cache_cleanup"] &= not any(hold["reason"] in active_reasons for hold in entry["holds"])
        # Backups are produced/verified by each data owner before removal. The
        # pure lifecycle analysis never treats a boolean or a pass as a backup.
        entry["resource_cleanup"] = False
        entry["issues"].sort()
        entry["holds"].sort(key=lambda value: (value["consumer"], value["reason"]))
    return {"version": 2, "policy_version": POLICY_VERSION, "jobs": sorted(jobs.values(), key=lambda value: value["job"]),
            "batches": sorted(batch_results, key=lambda value: value["batch"])}


def eligible_jobs(core, flow=None):
    return {entry["job"] for entry in analyze(core, flow)["jobs"] if entry["retire"]}
