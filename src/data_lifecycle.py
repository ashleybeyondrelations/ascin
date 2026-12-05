"""Resolve retirement checkpoints and concrete consumers without loading receipt bodies.

Used by runtime_data's offline builder. The same analysis is repeated immediately
before installation, so a preview never authorizes deleting a newly held case.
"""
import json


SETTLED = ("succeeded", "failed", "cancelled", "expired")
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


def analyze(core, flow=None):
    jobs = {row["id"]: {"job": row["id"], "issues": [], "checkpoint": None,
                         "retire": False, "resource_cleanup": False, "holds": []}
            for row in rows(core, "jobs", "id")}
    calls = {row["id"]: row for row in rows(core, "calls", "id,job,state,tool")}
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
            hold(call["job"], call["id"], "invocation is unsettled", "invocation reconciled")
    for assignment in rows(core, "assignments", "invocation,settings"):
        settings = decode(assignment["settings"], {})
        worker = settings.get("worker", {})
        if worker.get("reconcile") or worker.get("outcome", {}).get("kind") in ("unknown", "disconnected"):
            call = calls.get(assignment["invocation"], {})
            hold(call.get("job"), assignment["invocation"], "provider turn needs reconciliation", "turn settled and fenced")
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
    for notice in rows(flow, "originating_thread_outbox", "packet,job,sent"):
        if not notice["sent"]:
            hold(notice["job"], notice["packet"], "owner notice is pending", "notice delivered or explicitly retired")

    batch_results = []
    consumed = set()
    active_batches = set()
    for batch in rows(core, "production_batches", "id,request,members,stage,proof"):
        request = decode(batch["request"], {})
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
            if checkpoint:
                consumed.add(job)
            else:
                hold(job, batch["id"], "frozen batch still consumes member inputs", "batch delivered or canceled")
        if batch_job in jobs:
            jobs[batch_job]["checkpoint"] = checkpoint or ("batch-test-accepted" if test_done else None)
            jobs[batch_job]["resource_cleanup"] = test_done or closed
            if checkpoint:
                consumed.add(batch_job)
            else:
                hold(batch_job, batch["id"], "batch delivery is outstanding", "batch delivered or canceled")
        if not checkpoint:
            active_batches.add(batch["id"])
        batch_results.append({"batch": batch["id"], "job": batch_job, "checkpoint": checkpoint,
                              "resource_cleanup": test_done or closed, "members": sorted(member_jobs)})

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
        if job in cancelled:
            entry["checkpoint"] = "case-canceled"
            entry["resource_cleanup"] = True
        elif job in consumed:
            entry["checkpoint"] = "batch-delivered-or-canceled"
            entry["resource_cleanup"] = True
        elif individual:
            entry["checkpoint"] = "individual-test-accepted"
            entry["resource_cleanup"] = True
            hold(job, "pending-batcher", "reviewed source and tests await batch consumption", "batch delivered or case canceled")
        # A source job can host a utility child as well as an accepted case.
        for issue in issues:
            if issue["job"] == job and issue["state"] in ("running", "waiting", "blocked") and job not in cancelled:
                hold(job, issue["id"], "Flow case remains open", "case settled or explicitly canceled")
        entry["retire"] = entry["checkpoint"] in (
            "case-canceled", "batch-delivered", "batch-delivered-or-canceled") and not entry["holds"]
        entry["issues"].sort()
        entry["holds"].sort(key=lambda value: (value["consumer"], value["reason"]))
    return {"version": 1, "jobs": sorted(jobs.values(), key=lambda value: value["job"]),
            "batches": sorted(batch_results, key=lambda value: value["batch"])}


def eligible_jobs(core, flow=None):
    return {entry["job"] for entry in analyze(core, flow)["jobs"] if entry["retire"]}
