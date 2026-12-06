#!/usr/bin/env python3
"""Run an enrolled Flow receiver against the public Coordination API."""
import case_facts
import argparse
from contextlib import closing
import hashlib
import json
import os
import re
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import handoff_rehearsal as rehearsal
import installed_checks as installed
import regression_selection as regression
import migration_package as migrations
import originating_thread as thread
import route_overrides as routes
import notice_delivery
import job_retirement


SCRATCH_CLEANUP_ISSUE = "cleanup-disposable-scratch-live-v2"
COMPACT_STATUS_TOOL = "flow.status.compact.v1"
COMPACT_STATUS_STEPS = 16
COMPACT_STATUS_BYTES = 16 * 1024 - 128
MIGRATION_MEDIATOR = {
    "role":"batch-migration-mediator.flow.v1", "worker":"flow-batch-migration-mediator",
    "profile":"astra-6.2-medium.v1",
    "instruction":"Inspect the exact prior receipt and saved Migrator report in batch_evidence.migration_hold. "
                  "Inspect any failed readiness receipt. Decide the ordering, data mapping, or missing evidence "
                  "within the already approved members and targets. Report passed with the precise correction "
                  "for Migrator, or clarification with the owner's specific decision and the evidence. "
                  "Include your receipt inspections. Preserve both member intents and all acceptance gates.",
}
PROGRAM_ACCEPTOR = {
    "role":"batch-test-acceptor.flow.v2", "worker":"flow-batch-test-acceptor-v2",
    "profile":"terra-6.1-high.v1",
    "instruction":"Independently inspect Verify and every member source_regressions rerun receipt. "
                  "Compare each digest to the exact Reviewer ledger. Run any outstanding approved "
                  "test programs from batch_evidence.programs. To run one, report blocked with JSON "
                  '{"test_member":"member issue","recipe":{"invocation":"...","sha256":"...","size":123}}. '
                  "Use the reviewed Tester program, or write the case-specific Python program and export it "
                  "with artifact.put.v1. Read flow/acceptance_program.py for the protocol. The reviewed "
                  "actions in batch_evidence.program_actions collect observations. The reviewed utilities in "
                  "batch_evidence.program_utilities include registered disposable test tools that can create test state and collect observations, plus computational utilities. Inspect the "
                  "receiver receipt for every installed test before passing."
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


class Client:
    def __init__(self, url, token):
        address = urlsplit(url)
        if address.scheme != "https" and not (address.scheme == "http" and address.hostname in ("localhost", "127.0.0.1", "::1")):
            raise ValueError("Core requires HTTPS or a loopback address")
        self.url = url.rstrip("/")
        self.token = token
        self.http = build_opener(NoRedirect())

    def call(self, method, path, body=None):
        request = Request(self.url+path, method=method, headers={"Authorization":"Bearer "+self.token,
                          "Content-Type":"application/json"}, data=None if body is None else encode(body).encode())
        with self.http.open(request, timeout=10) as reply:
            return json.load(reply) if reply.status != 204 else None


def batch_definitions():
    return [json.loads(Path(__file__).with_name(name).read_text())
            for name in ("batch-delivery.json", "batch-delivery.v1.json", "batch-delivery.v2.json", "batch-delivery.v3.json")]


def batch_route(definition):
    route = batch_definitions()[0]
    if definition["steps"]["Acceptor"].get("passed") != "$production-eligible":
        raise ValueError("batch placement requires the accepted disposable maintenance route")
    batcher = route["batcher"]
    steps={**definition["steps"],"Batcher":{**batcher,"instruction":batcher["instruction"] + (
        " Use accepted_member and open_batches in this assignment to place the accepted change."
        " If an optional receipt is unavailable, continue with this evidence when it establishes compatibility."
        " Treat overlapping source paths as integration work for Implementer. Keep otherwise compatible changes together"
        " unless the intended behaviors conflict or an identified dependency requires a different batch."
        " When the intended scope explicitly permits independently deliverable units, propose a split with JSON keys"
        " reason and units. Each unit contains key, scope, and optional dependencies (earlier unit keys)."
        " Each unit will run through its own review and Test Acceptance before placement.")}}
    steps["Acceptor"]={**steps["Acceptor"],"passed":"Batcher"}
    return {**definition,"steps":steps,"batch_placement":True,"batch_route":route}


def open_store(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS issues(id TEXT PRIMARY KEY,job TEXT NOT NULL,request TEXT NOT NULL,
            definition TEXT NOT NULL,digest TEXT NOT NULL,stage TEXT NOT NULL,position INTEGER NOT NULL,
            state TEXT NOT NULL,detail TEXT NOT NULL,parent TEXT,touched INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS steps(issue TEXT,position INTEGER,stage TEXT,input TEXT,result TEXT,
            PRIMARY KEY(issue,position));
        CREATE TABLE IF NOT EXISTS case_fact_inputs(
            issue TEXT NOT NULL, position INTEGER NOT NULL, pins TEXT NOT NULL,
            manifest TEXT, PRIMARY KEY(issue,position));
        CREATE TABLE IF NOT EXISTS replies(id TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS retired_replies(id TEXT PRIMARY KEY,attempt TEXT NOT NULL,
            outcome_sha256 TEXT NOT NULL,retired_ms INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS published_eligibility(
            issue TEXT PRIMARY KEY REFERENCES issues(id));
        CREATE TABLE IF NOT EXISTS case_decisions(
            issue TEXT NOT NULL REFERENCES issues(id), parent TEXT NOT NULL,
            position INTEGER NOT NULL, decision TEXT NOT NULL, PRIMARY KEY(issue,parent));
        CREATE TABLE IF NOT EXISTS originating_threads(
            issue TEXT PRIMARY KEY REFERENCES issues(id), enrollment TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS originating_thread_notices(
            issue TEXT NOT NULL REFERENCES originating_threads(issue), gate TEXT NOT NULL,
            packet TEXT NOT NULL, PRIMARY KEY(issue,gate));
        CREATE TABLE IF NOT EXISTS originating_thread_outbox(
            packet TEXT PRIMARY KEY, issue TEXT NOT NULL REFERENCES originating_threads(issue),
            job TEXT NOT NULL, topic TEXT NOT NULL, body TEXT NOT NULL,
            sent INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS active_allowance_pauses(
            issue TEXT PRIMARY KEY REFERENCES issues(id), body TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS mediator_log_outbox(
            assignment TEXT NOT NULL, phase TEXT NOT NULL, body TEXT NOT NULL,
            PRIMARY KEY(assignment,phase));
        -- Older Flow versions recorded a Core-approved decision only in its first handoff.
        INSERT OR IGNORE INTO case_decisions
            SELECT issue,json_extract(input,'$.parent'),position,
                   json_extract(json_extract(input,'$.instructions'),'$.owner_decision')
            FROM steps
            WHERE json_type(input,'$.parent')='text'
              AND json_type(json_extract(input,'$.instructions'),'$.owner_decision')='text'
              -- Modern handoffs inherit the latest decision for context. It is
              -- not necessarily a continuation of this handoff's parent.
              AND json_type(json_extract(input,'$.instructions'),'$.continuation_delta') IS NULL
              AND json_type(input,'$.handoff_overflow.continuation_delta') IS NULL
              AND json_type(json_extract(input,'$.instructions'),'$.case_owner_decisions') IS NULL
              AND json_type(input,'$.handoff_overflow.case_owner_decisions') IS NULL;
        -- Resume legacy cases stopped solely by a second rejected routing proposal.
        UPDATE issues AS i SET state='running'
        WHERE i.state='blocked' AND json_extract(i.definition,'$.mediate')=i.stage
          AND json_type(i.definition,'$.mediation_routes')='object'
          AND EXISTS (
            SELECT 1 FROM steps s JOIN steps prior
              ON prior.issue=s.issue AND prior.position=s.position-1
            WHERE s.issue=i.id AND s.position=i.position-1 AND s.stage=i.stage AND prior.stage=i.stage
              AND json_extract(s.result,'$.id')=i.parent
              AND json_extract(s.result,'$.mediation_route_error')=i.detail
              AND json_type(prior.result,'$.mediation_route_error')='text'
          )
          AND NOT EXISTS (SELECT 1 FROM steps s WHERE s.issue=i.id AND s.position=i.position);
    """)
    routes.install(db)
    return db


def mediator_addenda(definition, history):
    if not definition.get("mediator_addenda"):
        return []
    mediator = definition["mediate"]
    return [
        {"occurrence": entry["id"], "receipt": entry["report_id"],
         "decision": entry["report"]["detail"]}
        for entry in history
        if entry["stage"] == mediator and entry["report"]["outcome"] == "passed"
        and not any(key in entry for key in ("mediation_route", "mediation_route_error", "scope_change_gate"))
    ]


def recovery_for(history, mediator):
    """Select the settled failure a corrective assignment was dispatched to address."""
    entry = next((item for item in reversed(history) if item["stage"] != mediator), None)
    if not entry or entry["report"]["outcome"] not in ("failed", "blocked") or not entry.get("report_id"):
        return None
    try:
        detail = json.loads(entry["report"]["detail"])
    except (TypeError, ValueError):
        return None
    key = detail.get("blocker") if isinstance(detail, dict) else None
    if (isinstance(key, dict) and set(key) == {"operation", "prerequisite", "recovery"}
            and all(isinstance(value, str) and re.fullmatch(r"[a-z0-9._:/-]{1,128}", value)
                    for value in key.values())):
        return {"report":entry["report_id"], **key}
    return None


SCOPE_CHANGE_ACTION = "scope_change"
SCOPE_FIELDS = ("revised_criteria", "outstanding_checks", "regression_replacement")
SCOPE_CHOICES = ("approve", "request_revision", "cancel")
ROUTING_FIELDS = {
    "next_stage": {"type": "string"},
    "return_stage": {"type": ["string", "null"]},
    "reason": {"type": "string", "non_blank": True, "max_bytes": 512},
    "work": {"type": "string", "non_blank": True, "max_bytes": 1024},
    "evidence": {"type": "array", "items": "distinct case receipt IDs", "min_items": 1, "max_items": 16},
}
ROUTING_OPTIONS = {
    "work_kind": {"enum": ["correction", "verify_unchanged", "coverage_only"]},
    **{field: {"type": "array", "items": "non-blank strings up to 256 UTF-8 bytes",
               "min_items": 1, "max_items": 4} for field in SCOPE_FIELDS if field != "regression_replacement"},
    "regression_replacement": {"type":"object", "required":["previous","regression","baseline","reason"]},
}


def routing_destinations(spec, history):
    origin = next((entry["stage"] for entry in reversed(history) if entry["stage"] != spec["mediate"]), None)
    routes = spec["mediation_routes"].get(origin, {})
    retained = any(entry.get("installed_patch") for entry in history)
    return origin, {stage: [None, *(target for target in returns if retained)]
                    for stage, returns in routes.items() if spec["steps"].get(stage, {}).get("role")}


def routing_dispatch(spec, history, issue):
    origin, destinations = routing_destinations(spec, history)
    return {
        "schema": "ascin.scope-change.v1",
        "action": SCOPE_CHANGE_ACTION,
        "required": ROUTING_FIELDS,
        "optional": ROUTING_OPTIONS,
        "case_state": {field: issue[field] for field in ("id", "digest", "stage", "position", "state", "parent")},
        "origin_stage": origin,
        "active_regression": regression.selected(history),
        "regression_replacement_candidates": regression.candidates(history),
        "allowed_destinations": destinations,
        "prerequisites": {
            "return_stage": "A direct return requires the retained candidate.",
            "verify_unchanged_or_coverage_only": "Tester must return to independent Reviewer with the retained patch.",
            "evidence": "Use exact receipt IDs from this case's settled history.",
            "authority": "Revised criteria or added checks require the owner. Pinned stages and grants always apply.",
        },
    }


def routing_receipts(history):
    available = {entry["id"]: entry["tool"] for item in history for entry in item.get("exports", [])}
    available.update({item["report_id"]: "case.report.v1" for item in history if item.get("report_id")})
    return available


def routing_text(value, limit):
    try:
        return isinstance(value, str) and bool(value.strip()) and len(value.encode("utf-8")) <= limit
    except UnicodeEncodeError:
        return False


def mediation_route(spec, history, result):
    """Validate a proposal before granting it any routing or scope effect."""
    detail = result["report"]["detail"]
    duplicates = set()

    def collect(pairs):
        fields = {}
        for key, value in pairs:
            if key in fields:
                duplicates.add(key)
            fields[key] = value
        return fields

    try:
        proposal = json.loads(detail, object_pairs_hook=collect)
    except (TypeError, ValueError, RecursionError) as error:
        if isinstance(detail, str) and detail.lstrip().startswith("{") and re.search(
                r'"(?:action|next_stage|return_stage)"\s*:', detail):
            raise ValueError("proposal: submit one valid JSON object") from error
        return None
    if not isinstance(proposal, dict) or not (
            set(proposal) & (ROUTING_FIELDS.keys() | ROUTING_OPTIONS.keys() | {"action"})):
        return None  # Ordinary case addenda use the existing handoff.
    errors = [f"{ascii(field)[:100]}: duplicate field" for field in sorted(duplicates)]
    for field in sorted(ROUTING_FIELDS.keys() - proposal.keys()):
        errors.append(f"{field}: required")
    for field in sorted(proposal.keys() - ROUTING_FIELDS.keys() - ROUTING_OPTIONS.keys() - {"action"}):
        errors.append(f"{ascii(field)[:100]}: unsupported field")
    action = proposal.get("action")
    if ("action" in proposal and action != SCOPE_CHANGE_ACTION
            or action is None and any(field in proposal for field in SCOPE_FIELDS)):
        errors.append(f"action: use {SCOPE_CHANGE_ACTION} for scope proposals")
    for field in ("reason", "work"):
        limit = ROUTING_FIELDS[field]["max_bytes"]
        if field in proposal and not routing_text(proposal[field], limit):
            errors.append(f"{field}: enter non-blank text up to {limit} UTF-8 bytes")
    for field in ("revised_criteria", "outstanding_checks"):
        values = proposal.get(field)
        if field in proposal and (not isinstance(values, list) or not 1 <= len(values) <= 4
                                  or not all(routing_text(value, 256) for value in values)):
            errors.append(f"{field}: enter one to four non-blank strings up to 256 UTF-8 bytes each")
    _, destinations = routing_destinations(spec, history)
    stage, target = proposal.get("next_stage"), proposal.get("return_stage")
    allowed_stage = isinstance(stage, str) and stage in destinations
    if "next_stage" in proposal and not allowed_stage:
        errors.append("next_stage: choose an allowed destination from the pinned route")
    if "return_stage" in proposal and target is not None and (
            not isinstance(target, str) or not allowed_stage or target not in destinations[stage]):
        errors.append("return_stage: choose an allowed return with its required evidence, or use null")
    kind = proposal.get("work_kind", "correction")
    if kind not in ROUTING_OPTIONS["work_kind"]["enum"]:
        errors.append("work_kind: choose correction, verify_unchanged or coverage_only")
    elif kind != "correction" and (stage, target) != ("Tester", "Reviewer"):
        errors.append("work_kind: retained-candidate work requires Tester with return_stage Reviewer")
    available = routing_receipts(history)
    refs = proposal.get("evidence")
    if "evidence" in proposal:
        if not isinstance(refs, list) or not 1 <= len(refs) <= 16:
            errors.append("evidence: list one to sixteen exact case receipt IDs")
        else:
            seen = set()
            for index, ref in enumerate(refs):
                if not isinstance(ref, str) or ref not in available:
                    errors.append(f"evidence[{index}]: use a receipt from this case")
                elif ref in seen:
                    errors.append(f"evidence[{index}]: duplicate receipt")
                else:
                    seen.add(ref)
    if "regression_replacement" in proposal:
        try:
            regression.validate(proposal["regression_replacement"], regression.candidates(history), regression.selected(history))
        except ValueError as error:
            errors.append(str(error))
    if errors:
        raise ValueError("; ".join(errors[:24]))
    return {**proposal, "evidence": [{"id":ref, "tool":available[ref]} for ref in refs]}


def applied_scope(history):
    scope = {}
    for item in history:
        if item.get("scope_change_decision", {}).get("choice") != "approve":
            continue
        plan = item["mediation_route"]
        if "revised_criteria" in plan:
            scope["revised_criteria"] = plan["revised_criteria"]
        if "outstanding_checks" in plan:
            scope["outstanding_checks"] = list(dict.fromkeys(
                scope.get("outstanding_checks", []) + plan["outstanding_checks"]))
    return scope


def supplemental_coverage(history):
    return list({ref["invocation"]: ref for step in history
                 for ref in step.get("supplemental_coverage", [])}.values())


def scope_change_gate(issue, spec, history, result, proposal):
    binding = {
        "issue": issue["id"], "gate": result["id"], "definition": issue["digest"],
        "report": result["report_id"],
        "proposal_sha256": hashlib.sha256(result["report"]["detail"].encode()).hexdigest(),
    }
    scope = applied_scope(history)
    prior_checks = scope.get("outstanding_checks", [])
    batch = next((item["batch_acceptance"] for item in reversed(history) if item.get("batch_acceptance")), None)
    return {
        "binding": binding,
        "position": issue["position"],
        "predecessor": issue["parent"],
        "proposal": proposal,
        "current_scope": scope,
        "expected_remaining_checks": {
            "pinned_stages": [stage for stage in (
                "Reviewer", "Compile", "InspectMigration", "RehearseMigration", "Deploy", "Verify",
                "Acceptor", "Batcher", "AcceptProduction") if stage in spec["steps"]],
            "outstanding_checks": list(dict.fromkeys(prior_checks + proposal.get("outstanding_checks", []))),
            "batch_assertions": batch["plan"]["assertions"] if batch else [],
        },
        "choices": list(SCOPE_CHOICES),
    }


class Flow:
    def __init__(self, db, core, receiver, definition, delivery, compiler=None, *,
                 thread_delivery=None, thread_public_key=None, thread_job=thread.JOB,
                 acceptance_delivery=None, acceptance_job=None):
        self.thread_delivery = thread_delivery
        self.thread_job = thread_job
        self.thread_public_key = thread_public_key
        self.acceptance_delivery = acceptance_delivery if acceptance_job else thread_delivery
        self.acceptance_job = acceptance_job or thread_job
        self.delivery = delivery
        self.compiler = compiler
        self.disposable_approver = None
        self.utility_enrollment = None
        self.batch_uses_disposable = False
        self.db, self.core, self.receiver, self.definition = db, core, receiver, definition
        database = db.execute("PRAGMA database_list").fetchone()[2]
        policy = Path(database).parent / "job-retirement-policy.json" if database else None
        self.retirement_policy = policy if policy and policy.is_file() else None
        self._retirement_wake_at = 0
        self.mediator_logging = False
        self.mediator_logging_managed = False
        self._mediator_retry_at = 0

    def refresh_mediator_logging(self):
        try:
            settings = self.core.call("GET", "/mediator-log-settings")
            self.mediator_logging = settings.get("enabled") is True
            self.mediator_logging_managed = True
        except HTTPError as error:
            if error.code in (403, 404):
                # Older Core / unqualified Flow; keep the existing route callable.
                self.mediator_logging = False
                self.mediator_logging_managed = False
            else:
                print("Mediator log settings observation pending", file=sys.stderr, flush=True)
        except (URLError, TimeoutError, ConnectionError, ValueError, AttributeError):
            print("Mediator log settings observation pending", file=sys.stderr, flush=True)

    def mediation_observation(self, assignment, phase, status, *, stage_before=None,
                              stage_after=None, state_after=None, diagnostic=None,
                              blocked_stage=None, blocked_reason=None):
        if not self.mediator_logging or not assignment:
            return
        # Called inside the state transition's existing transaction. Only the
        # facts decided by Flow are transferred; the Core adds receipt metadata.
        event = {"phase":phase, "status":status, "stage_before":stage_before,
                 "stage_after":stage_after, "state_after":state_after,
                 "diagnostic":diagnostic, "blocked_stage":blocked_stage,
                 "blocked_reason":blocked_reason, "utc_ms":time.time_ns()//1_000_000}
        for key in ("stage_before", "stage_after", "state_after", "diagnostic",
                    "blocked_stage", "blocked_reason"):
            if event[key] is not None:
                event[key] = str(event[key])[:8192]
        try:
            self.db.execute("INSERT OR IGNORE INTO mediator_log_outbox VALUES(?,?,?)",
                            (assignment, phase, encode(event)))
        except sqlite3.Error as error:
            print(f"Mediator log observation pending: {error}", file=sys.stderr, flush=True)

    def flush_mediator_log(self):
        # Drain accepted observations even after disablement; no worker is involved.
        if time.monotonic() < self._mediator_retry_at:
            return
        try:
            pending = self.db.execute("SELECT * FROM mediator_log_outbox ORDER BY rowid LIMIT 1").fetchall()
            for row in pending:
                self.core.call("PUT", "/mediator-log-events/" + row["assignment"], json.loads(row["body"]))
                with self.db:
                    self.db.execute("DELETE FROM mediator_log_outbox WHERE assignment=? AND phase=?",
                                    (row["assignment"], row["phase"]))
        except (HTTPError, URLError, TimeoutError, ConnectionError, sqlite3.Error) as error:
            # A failure is diagnostic, not a replacement for the actual transition.
            self._mediator_retry_at = time.monotonic() + 5
            print(f"Mediator log delivery pending: {type(error).__name__}", file=sys.stderr, flush=True)

    def case_decisions(self, issue):
        return [dict(row) for row in self.db.execute(
            "SELECT parent,decision FROM case_decisions WHERE issue=? ORDER BY position,parent",(issue,))]

    def pin_definition(self):
        steps = self.definition["steps"]
        latest = {stage: node for stage, node in steps.items() if node.get("brief_revision") == "latest"}
        if not latest:
            return self.definition
        available = self.core.call("GET", "/resolve/role-briefs")
        pinned = dict(steps)
        for stage, node in latest.items():
            binding = available.get(node.get("worker"))
            if not binding or binding["role"] != node.get("role"):
                raise ValueError(f"{stage} has no authorized role brief for its configured worker")
            pinned[stage] = {**node, "brief_revision": binding["brief_revision"]}
        return {**self.definition, "steps": pinned}

    def describe(self, issue):
        steps = [{"position":r["position"], "stage":r["stage"], "receipt":json.loads(r["result"]) if r["result"] else None}
                 for r in self.db.execute("SELECT * FROM steps WHERE issue=? ORDER BY position", (issue["id"],))]
        case_sources={
            "owner_decisions":self.case_decisions(issue["id"]),
            "evidence":[{"stage":step["stage"],"occurrence":step["receipt"]["id"],
                         "id":entry["id"],"tool":entry["tool"]}
                        for step in steps if step["receipt"]
                        for entry in step["receipt"].get("exports",[])],
        }
        overflow, approvals = [], []
        for row in self.db.execute("SELECT position,input FROM steps WHERE issue=? AND input IS NOT NULL ORDER BY position",
                                   (issue["id"],)):
            body = json.loads(row["input"])
            occurrence = "occ-"+digest([issue["id"],row["position"]])[:36]
            if body.get("handoff_overflow"):
                overflow.append(occurrence)
            if body.get("review_approval"):
                approvals.append(occurrence)
        if overflow:
            case_sources["handoff_overflow"] = overflow
        if approvals:
            case_sources["review_approvals"] = approvals
        definition = json.loads(issue["definition"])
        addenda = mediator_addenda(definition,
                                  [step["receipt"] for step in steps if step["receipt"]])
        if addenda:
            case_sources["mediator_addenda"] = addenda
        status = {k:issue[k] for k in ("id","digest","stage","state","detail","position")} | {
            "steps":steps,"case_sources":case_sources}
        if definition.get("route_overrides"):
            status["route_override"] = routes.read(self.db, issue["id"])
        if halt := next((step["receipt"]["halt"] for step in reversed(steps)
                         if step["receipt"] and step["receipt"].get("halt")), None):
            status["last_halt"] = halt
        status["role_briefs"] = {stage: node.get("brief_revision", node["role"])
                                for stage, node in definition["steps"].items() if "role" in node}
        if issue["id"] == SCRATCH_CLEANUP_ISSUE:
            for step in reversed(steps):
                receipt = step["receipt"]
                if step["stage"] == "Verify" and receipt:
                    reference = receipt.get("observed", {}).get("scratch_probe")
                    if reference:
                        status["scratch_probe"] = reference
                    break
        notices = [dict(row) for row in self.db.execute(
            "SELECT gate,packet FROM originating_thread_notices WHERE issue=? ORDER BY rowid", (issue["id"],))]
        if notices:
            status["owner_scope_notices"] = notices
        if issue["state"] == "waiting":
            pause = self.db.execute("SELECT body FROM active_allowance_pauses WHERE issue=?",
                                    (issue["id"],)).fetchone()
            if pause:
                status["allowance_pause"] = json.loads(pause["body"])
        settled = [step["receipt"] for step in steps if step["receipt"] and step["position"] < issue["position"]]
        if scope := applied_scope(settled):
            status["applied_scope"] = scope
        if issue["state"] == "waiting" and steps and steps[-1]["position"] == issue["position"]:
            if gate := (steps[-1]["receipt"] or {}).get("scope_change_gate"):
                status["scope_change_gate"] = gate
        if issue["state"] == "eligible" and self.eligibility_published(issue["id"]):
            batches = self.delivery.call("GET", "/production-eligibility/" + issue["id"])
            if isinstance(batches, dict):
                if "waiting" in batches:
                    status["production_waiting"] = batches["waiting"]
                if "split" in batches:
                    status["production_units"] = batches["split"]
                    status["production_delivered"] = batches["delivered"]
                batches = batches["batches"]
            status["production_batches"] = batches
            if batches and batches[-1]["stage"] == "accepted":
                status.update(stage="AcceptProduction", state="accepted")
        status["owner_notice_deliveries"] = notice_delivery.describe(self.db, issue["id"])
        return status

    def compact_status(self, issue):
        """Bounded observations point to receipts; full history remains an explicit v1 read."""
        rows = list(self.db.execute(
            "SELECT position,stage,result FROM steps WHERE issue=? ORDER BY position DESC LIMIT ?",
            (issue["id"], COMPACT_STATUS_STEPS)))
        steps = []
        for row in reversed(rows):
            source = json.loads(row["result"]) if row["result"] else None
            receipt = None
            if source:
                receipt = {key:source[key] for key in ("id", "report_id", "parent", "state") if key in source}
                if source.get("report"):
                    receipt["report"] = {"outcome":source["report"].get("outcome")}
                if source.get("scope_gate"):
                    receipt["scope_gate"] = True
            steps.append({"position":row["position"], "stage":row["stage"], "receipt":receipt})
        count = self.db.execute("SELECT count(*) FROM steps WHERE issue=?", (issue["id"],)).fetchone()[0]
        decisions = [{"parent":row["parent"], "decision_sha256":digest(row["decision"])} for row in
                     self.db.execute("SELECT parent,decision FROM case_decisions WHERE issue=? "
                                     "ORDER BY position DESC,parent LIMIT 16", (issue["id"],))]
        status = {key:issue[key] for key in ("id", "digest", "stage", "state", "position")}
        status.update(schema=COMPACT_STATUS_TOOL, detail=issue["detail"][:512], steps=steps,
                      step_count=count, steps_truncated=count > len(steps),
                      case_sources={"owner_decisions":decisions},
                      detail_tool="flow.status.v1")
        if issue["state"] == "eligible" and self.eligibility_published(issue["id"]):
            batches = self.delivery.call("GET", "/production-eligibility/"+issue["id"])
            if isinstance(batches, dict):
                waiting = batches.get("waiting")
                if waiting:
                    placement = waiting.get("placement") or {}
                    status["production_waiting"] = {"placement":{
                        key:placement[key] for key in ("job", "batch", "revision") if key in placement}}
                batches = batches["batches"]
            status["production_batches"] = [
                {key:batch[key] for key in ("id", "batch_job", "stage", "revision") if key in batch}
                for batch in batches[-4:]]
            if batches and batches[-1]["stage"] == "accepted":
                status.update(stage="AcceptProduction", state="accepted")
        if len(encode(status).encode()) > COMPACT_STATUS_BYTES:
            raise ValueError("compact status exceeds its bounded contract")
        return status

    def publish_compact_status(self):
        """Only changed summaries replace the current row; unchanged waits write nothing."""
        now = time.monotonic()
        if now < getattr(self, "_compact_status_at", 0):
            return
        self._compact_status_at = now + 1
        published = getattr(self, "_compact_published", {})
        for issue in self.db.execute("SELECT * FROM issues ORDER BY rowid").fetchall():
            if issue["id"] in published and issue["state"] not in ("running", "waiting", "eligible"):
                # Publish a final transition once, then stop observing settled cases.
                prior_state, _ = published[issue["id"]]
                if prior_state == issue["state"]:
                    continue
            summary = self.compact_status(issue)
            revision = digest(summary)
            if published.get(issue["id"], (None,None))[1] != revision:
                self.receiver.call("PUT", "/status/"+issue["id"], {"job":issue["job"], "summary":summary})
                published[issue["id"]] = (issue["state"], revision)
        self._compact_published = published

    def start_issue(self, work):
        ident = work["id"]
        text = work["input"]["request"]
        if not text.strip() or len(text.encode()) > 4096:
            return {"error":"expected a feature request within 4096 bytes"}
        enrollment = work["input"].get("originating_thread")
        if "originating_thread" in work["input"]:
            if self.thread_public_key is None or self.thread_delivery is None:
                return {"error":"originating-thread callbacks are unavailable on this route"}
            try:
                binding = thread.verify_enrollment(enrollment, self.thread_public_key)
            except (ValueError, OSError, TimeoutError, subprocess.TimeoutExpired):
                return {"error":"invalid originating-thread enrollment"}
            origin = work.get("origin", {})
            owner = origin.get("owner")
            if (not owner or origin.get("caller") != "participant:" + owner
                    or (binding["owner"], binding["job"], binding["issue"]) != (owner, work["job"], ident)):
                return {"error":"thread enrollment does not match the authenticated case owner and start"}
        try:
            definition = self.pin_definition()
        except ValueError as error:
            return {"error": str(error)}
        if ident.startswith("batch-utility-case-"):
            steps = dict(definition["steps"])
            steps["Reviewer"] = {**steps["Reviewer"], "passed":"EnrollUtility"}
            steps["EnrollUtility"] = {}
            definition = {**definition, "steps":steps, "installed_checks":False,
                          "batch_acceptance_plans":False, "batch_placement":False,
                          "automatic_disposable":False, "utility_case":True}
        if ident.startswith("batch-repair-case-"):
            try:
                managed = json.loads(text)
                repair = managed["batch_disposable_repair"]
                if not isinstance(repair, dict):
                    raise ValueError("missing frozen repair context")
            except (ValueError, KeyError, TypeError):
                return {"error":"managed repair requires its frozen batch context"}
            definition = {**definition,"batch_disposable_repair":repair}
        if definition.get("handoff_rehearsal"):
            if not rehearsal.selected(ident, text):
                return {"error": "this disposable route accepts the fixed handoff rehearsal brief"}
            active = self.db.execute(
                "SELECT 1 FROM issues WHERE state IN ('running', 'waiting') "
                "AND json_extract(definition, '$.rehearsal_case')=1 LIMIT 1"
            ).fetchone()
            if active:
                return {"error": "one handoff rehearsal is already active on this disposable route"}
            steps = dict(definition["steps"])
            steps["Compile"] = {**steps["Compile"], "passed": "RehearsalTamper"}
            steps["RehearsalTamper"] = {**steps["Deploy"], "passed": "Deploy"}
            steps["Acceptor"] = {**steps["Acceptor"], "passed": None}
            definition = {**definition, "steps": steps, "rehearsal_case": True}
        if ident.startswith("batch-unit-"):
            try:
                followup = self.core.call("GET","/batch-followup-child/"+ident)
            except HTTPError as error:
                if error.code != 404:
                    raise
            else:
                definition = {**definition,"managed_followup":followup}
                if followup["kind"] == "Mediator":
                    steps = dict(definition["steps"])
                    first = definition["first"]
                    steps[first] = {**steps[first],"passed":"Mediator"}
                    steps["Mediator"] = {**steps["Mediator"],"passed":"Tester"}
                    definition["steps"] = steps
        definition_digest = digest(definition)
        self.db.execute(
            "INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail) "
            "VALUES(?,?,?,?,?,?,0,'running','')",
            (ident, work["job"], text, encode(definition), definition_digest, definition["first"]))
        if enrollment is not None:
            self.db.execute("INSERT INTO originating_threads VALUES(?,?)", (ident, encode(enrollment)))
        return {"issue":ident,"definition":definition_digest}

    def enqueue_owner_notice(self, issue, job, topic, packet, fields):
        enrollment = self.db.execute(
            "SELECT enrollment FROM originating_threads WHERE issue=?", (issue,)).fetchone()
        if enrollment:
            body = {**fields, "issue":issue, "notice":packet,
                    "enrollment":json.loads(enrollment["enrollment"])}
            self.db.execute(
                "INSERT INTO originating_thread_outbox(packet,issue,job,topic,body) VALUES(?,?,?,?,?) "
                "ON CONFLICT(packet) DO NOTHING", (packet, issue, job, topic, encode(body)))

    def queue_scope_notice(self, issue, predecessor):
        scope = predecessor.get("scope_gate")
        if not predecessor.get("awaiting_owner") or not scope or self.thread_delivery is None:
            return
        gate = predecessor["id"]
        if self.db.execute("SELECT 1 FROM originating_thread_notices WHERE issue=? AND gate=?",
                           (issue, gate)).fetchone():
            return
        evidence = {entry["id"]:entry["tool"] for entry in predecessor.get("exports", [])}
        if repeat := predecessor.get("repeated_blocker"):
            evidence.update({repeat["previous_report"]:"case.report.v1",repeat["report"]:"case.report.v1"})
        fields = {**scope, "gate":gate,
                  "evidence":[{"id":ref, "tool":evidence[ref]} for ref in sorted(evidence)]}
        self.enqueue_owner_notice(issue, self.thread_job, thread.TOPIC, thread.packet_id(issue, gate), fields)

    def wait_for_scope_change(self, issue, result, gate):
        result["scope_change_gate"] = gate
        binding = gate["binding"]
        detail = "Owner decision required for scope change " + binding["gate"]
        with self.db:
            updated = self.db.execute(
                "UPDATE issues SET state='waiting',detail=? WHERE id=? AND position=? "
                "AND state IN ('running','waiting') AND parent IS ? AND digest=? "
                "AND EXISTS (SELECT 1 FROM steps WHERE issue=? AND position=? AND result IS NULL)",
                (detail, issue["id"], issue["position"], issue["parent"], issue["digest"],
                 issue["id"], issue["position"]))
            if not updated.rowcount:
                return
            self.db.execute("UPDATE steps SET result=? WHERE issue=? AND position=?",
                            (encode(result), issue["id"], issue["position"]))
            self.mediation_observation(result["id"], "flow-owner-pending", "owner-pending",
                                       stage_before=issue["stage"], state_after="waiting",
                                       diagnostic="Scope proposal requires owner approval")
            if self.thread_delivery:
                choices = [encode({**binding, "choice": choice}) for choice in gate["choices"]]
                fields = {
                    "gate": binding["gate"], "role": result["role"],
                    "question": ("Review this exact scope proposal and remaining checks: " + encode(gate)
                                 + "\nSubmit one JSON string to Core /continue: " + " or ".join(choices)),
                    "decisions": [{"type":"string", "non_blank":True, "max_bytes":4096}],
                    "evidence": gate["proposal"]["evidence"],
                }
                self.enqueue_owner_notice(issue["id"], self.thread_job, thread.TOPIC,
                                          thread.packet_id(issue["id"], binding["gate"]), fields)

    def settle_scope_change(self, issue, result):
        gate = result["scope_change_gate"]
        binding = gate["binding"]
        if result.get("scope_change_decision") or binding["issue"] != issue["id"]:
            return
        if (issue["state"], issue["position"], issue["parent"], issue["digest"]) != (
                "waiting", gate["position"], gate["predecessor"], binding["definition"]):
            return
        occurrence = self.core.call("GET", "/occurrences/" + binding["gate"])
        if (occurrence.get("id"), occurrence.get("issue"), occurrence.get("definition"),
                occurrence.get("report_id"), occurrence.get("report")) != (
                binding["gate"], binding["issue"], binding["definition"], binding["report"], result["report"]):
            return
        answer = occurrence.get("continuation")
        if not answer:
            return
        try:
            decision = json.loads(answer)
        except (TypeError, ValueError, RecursionError):
            return
        if (not isinstance(decision, dict) or decision.get("choice") not in gate["choices"]
                or decision != {**binding, "choice": decision["choice"]}):
            return
        choice = decision["choice"]
        result["scope_change_decision"] = decision
        if choice == "approve":
            result["mediation_route"] = gate["proposal"]
            successor, state = gate["proposal"]["next_stage"], "running"
        elif choice == "request_revision":
            successor, state = issue["stage"], "running"
        else:
            successor, state = None, "cancelled"
        with self.db:
            current = self.db.execute("SELECT position,state,parent,digest FROM issues WHERE id=?", (issue["id"],)).fetchone()
            if tuple(current) != (issue["position"],issue["state"],issue["parent"],issue["digest"]):
                return
            if choice == "approve" and gate["proposal"].get("route_override"):
                routes.apply(self.db, issue, gate["proposal"]["route_override"])
            if choice == "cancel":
                routes.clear(self.db, issue["id"], "cancelled")
            if self.settle_step(issue, result, successor, state, "Owner scope decision: " + choice, binding["gate"]):
                self.db.execute("INSERT INTO case_decisions VALUES(?,?,?,?)",
                                (issue["id"], binding["gate"], issue["position"], answer))

    def queue_acceptance_notice(self, issue, result, history, next_action):
        if self.acceptance_delivery is None or not self.db.execute(
            "SELECT 1 FROM originating_threads WHERE issue=?", (issue,)).fetchone():
            return
        if self.db.execute("SELECT 1 FROM originating_thread_outbox WHERE issue=? AND topic=?",
                           (issue, thread.ACCEPTANCE_TOPIC)).fetchone():
            return
        deployed = next((entry["observed"] for entry in reversed(history)
                         if entry["stage"] == "Deploy" and entry["report"]["outcome"] == "passed"), {})
        artifact = deployed.get("artifact_sha256")
        if not artifact:
            return
        report = result["report_id"]
        fields = {"report":report, "outcome":"passed", "target":deployed.get("target_hub") or "disposable",
                  "artifact":artifact, "next_action":next_action}
        self.enqueue_owner_notice(issue, self.acceptance_job, thread.ACCEPTANCE_TOPIC,
                                  thread.acceptance_packet_id(issue, report), fields)

    def sync_allowance_pause(self, issue, assignment, receipt):
        pauses = receipt.get("allowance_pauses", [])
        paused = receipt["state"] == "allowance-paused"
        if not pauses and paused:
            # Older Coordinators expose only the reason. Preserve that information
            # and the old decision paths without inventing a counter or UTC date.
            reason = receipt["detail"]
            kinds = {"provider time":"provider-time", "job time":"job-time",
                     "job token":"job-token", "office token":"office-token"}
            kind = next((kind for prefix, kind in kinds.items() if reason.startswith(prefix)), "unknown")
            pauses = [{"id":"legacy-" + digest([assignment, reason])[:40], "kind":kind, "detail":reason}]
        if not pauses and issue["state"] != "waiting":
            return False

        with self.db:
            current = None
            for pause in pauses:
                role = receipt["role"]
                current = {**pause, "assignment":assignment, "role":role,
                           "decisions":thread.allowance_decisions(assignment, pause["id"])}
                if self.thread_delivery:
                    packet = thread.allowance_packet_id(issue["id"], assignment, pause["id"])
                    allowance = {key:value for key,value in current.items() if key != "role"}
                    self.enqueue_owner_notice(issue["id"], self.thread_job, thread.ALLOWANCE_TOPIC, packet,
                                              {"role":role, "allowance":allowance})
            if paused:
                self.db.execute("INSERT INTO active_allowance_pauses VALUES(?,?) "
                                "ON CONFLICT(issue) DO UPDATE SET body=excluded.body",
                                (issue["id"], encode(current)))
                self.db.execute("UPDATE issues SET state='waiting',detail=? WHERE id=?",
                                (f"{current['detail']}; continue assignment {assignment}", issue["id"]))
                return True
            prior = self.db.execute("DELETE FROM active_allowance_pauses WHERE issue=?", (issue["id"],))
            if receipt["state"] == "cancelled" and (pauses or prior.rowcount):
                self.db.execute("UPDATE issues SET state='cancelled',detail=? WHERE id=?",
                                (receipt.get("detail") or "Allowance pause cancelled by the owner", issue["id"]))
                return True
        return False

    def publish_owner_notice(self):
        notice_delivery.initialize(self.db)
        routes = {thread.TOPIC:(self.thread_job, self.thread_delivery),
                  thread.ALLOWANCE_TOPIC:(self.thread_job, self.thread_delivery),
                  thread.ACCEPTANCE_TOPIC:(self.acceptance_job, self.acceptance_delivery)}
        pending = self.db.execute(
            "SELECT * FROM originating_thread_outbox WHERE sent=0 "
            "AND NOT EXISTS (SELECT 1 FROM owner_delivery_status d "
            "WHERE d.packet=originating_thread_outbox.packet AND d.state='resolved-before-delivery') "
            "AND ((topic IN (?,?) AND job=?) OR (topic=? AND job=?)) ORDER BY attempts,rowid LIMIT 1",
            (thread.TOPIC, thread.ALLOWANCE_TOPIC, self.thread_job if self.thread_delivery else None,
             thread.ACCEPTANCE_TOPIC, self.acceptance_job if self.acceptance_delivery else None)).fetchone()
        if not pending:
            return
        packet, topic = pending["packet"], pending["topic"]
        job, delivery = routes[topic]
        body = json.loads(pending["body"])
        path = f"/jobs/{job}/messages/{packet}"
        try:
            try:
                delivery.call("PUT", path, {"topic":topic, "body":body})
            except HTTPError as error:
                if error.code != 409 or topic != thread.TOPIC:
                    raise
                # Recover a pre-upgrade packet committed by Core before Flow saved its acknowledgment.
                body.pop("evidence")
                delivery.call("PUT", path, {"topic":topic, "body":body})
        except (URLError, TimeoutError, ConnectionError) as error:
            with self.db:
                self.db.execute("UPDATE originating_thread_outbox SET attempts=attempts+1 WHERE packet=?",
                                (packet,))
            print(f"Owner notice {packet} could not be queued: {error}", file=sys.stderr, flush=True)
            return
        with self.db:
            self.db.execute("UPDATE originating_thread_outbox SET body=?,sent=1 WHERE packet=?",
                            (encode(body), packet))
            if topic == thread.TOPIC:
                self.db.execute("INSERT OR IGNORE INTO originating_thread_notices VALUES(?,?,?)",
                                (pending["issue"], body["gate"], packet))

    def status_record(self, resource, key):
        if not isinstance(key, str) or not (1 <= len(key) <= 64 and
                key.isascii() and all(char.isalnum() or char == "-" for char in key)):
            return None
        try:
            return self.core.call("GET", f"/{resource}/{key}")
        except HTTPError as error:
            if error.code in (401, 403, 404):
                return None
            raise

    def batch_status(self, work):
        job = work["input"]["issue"]
        if "batch_status" in work:
            # Coordination has already checked the original caller's batch access.
            snapshot = work["batch_status"]
        else:
            # Receivers without a claim snapshot can only read their own job context.
            if job != work["job"]:
                return None
            draft = self.status_record("batch-jobs", job)
            if not draft:
                return None
            snapshot = {"draft": draft,
                        "batch": self.status_record("production-batches", draft.get("attempt"))}
        if not snapshot:
            return None
        draft = snapshot["draft"]
        if draft["job"] != job:
            return None
        status = {"kind": "batch", "job": job, "revision": draft["revision"], "members": draft["issues"]}
        if not draft["attempt"]:
            return status

        batch = snapshot["batch"]
        if not batch or batch["id"] != draft["attempt"]:
            return None
        request = batch["request"]
        if (request["batch_job"] != job or
                request.get("revision", request.get("batch_revision")) != draft["revision"]):
            return None

        def receipt(key):
            if "receipts" in snapshot:
                return snapshot["receipts"].get(key)
            return self.status_record("invocations", key)

        members = batch["members"]
        status.update(attempt=batch["id"], members=[member["issue"] for member in members],
                      stage=batch["stage"])
        if batch.get("detail"):
            status["hold_reason"] = batch["detail"]

        proof = batch["proof"]
        accepted = proof.get("acceptances") or {}
        status["acceptances"] = {}
        status["acceptance_occurrences"] = {}
        for member in members:
            issue = member["issue"]
            report = accepted.get(issue)
            if report:
                status["acceptances"][issue] = {
                    "id": report["id"], "report": {"outcome": report["report"]["outcome"]},
                    "occurrence": report.get("occurrence"),
                }
            occurrence = member.get("production_occurrence") or (report or {}).get("occurrence")
            observed = receipt(occurrence)
            if observed:
                status["acceptance_occurrences"][issue] = {
                    "id": observed["id"], "state": observed["state"],
                }

        production = proof.get("production") or {}
        observation = production.get("observation")
        if observation:
            observed = receipt(observation) or {}
            release = production.get("release")
            release_id = release.get("release_id") if isinstance(release, dict) else release
            status["serving_release"] = {
                "id": observation, "state": observed.get("state"),
                "result": {"release_id": release_id, "generation": production.get("generation")},
            }
        return status

    def receive(self):
        work = self.receiver.call("POST","/claim")
        if not work:
            return
        with self.db:
            saved = self.db.execute("SELECT * FROM replies WHERE id=?",(work["id"],)).fetchone()
            if saved:
                if saved["attempt"] != work["attempt"]:
                    raise ValueError("receiver attempt changed")
                outcome = json.loads(saved["outcome"])
            else:
                if work["tool"] == "flow.start.v1":
                    outcome = self.start_issue(work)
                elif work["tool"] in ("flow.status.v1", COMPACT_STATUS_TOOL):
                    issue = self.db.execute("SELECT * FROM issues WHERE id=? AND job=?",(work["input"]["issue"],work["job"])).fetchone()
                    if work["tool"] == COMPACT_STATUS_TOOL and issue:
                        outcome = self.compact_status(issue)
                        revision = digest(outcome)
                        if work["input"].get("revision") not in (None, revision):
                            outcome = {"error":"compact status revision changed"}
                        else:
                            outcome["observation_revision"] = revision
                    else:
                        outcome = self.describe(issue) if issue else self.batch_status(work)
                    if outcome is None:
                        outcome = {"error":"issue outside caller job"}
                elif work["tool"] == "monitor.health.v1":
                    outcome = {"site_id":"ascin-flow"}
                elif work["tool"] == job_retirement.TOOL:
                    try:
                        outcome = job_retirement.enqueue(work, self.retirement_policy)
                    except ValueError as error:
                        outcome = {"error": str(error)}
                else:
                    outcome = {"error":"operation outside enrolled Flow contract"}
                self.db.execute("INSERT INTO replies VALUES(?,?,?)",(work["id"],work["attempt"],encode(outcome)))
        report = {"attempt":work["attempt"], "outcome":outcome}
        retired = self.db.execute("SELECT * FROM retired_replies WHERE id=?", (work["id"],)).fetchone()
        if retired:
            if retired["attempt"] != work["attempt"] or not outcome.get("retired") or outcome.get("invocation") != work["id"]:
                raise ValueError("retired observation identity conflicts with the saved reply")
            report["retired_outcome_sha256"] = retired["outcome_sha256"]
        self.receiver.call("PUT","/outcomes/"+work["id"],report)

    def health(self):
        for binding in self.receiver.call("GET","/connectors"):
            if not binding["revoked"] and binding["spec"]["expected_site"] == "ascin-flow":
                self.receiver.call("PUT",f"/connectors/{binding['revision']}/health",{"connected":True,"reported_site":"ascin-flow"})

    def eligibility_published(self, issue):
        return self.db.execute("SELECT 1 FROM published_eligibility WHERE issue=?", (issue,)).fetchone()

    def record_eligibility(self, issue):
        history = {row["stage"]: json.loads(row["result"]) for row in self.db.execute(
            "SELECT stage,result FROM steps WHERE issue=? AND result IS NOT NULL ORDER BY position", (issue["id"],))}
        receipts = {
            "publication": self.candidate_receipt(history),
            "deployment": history["Deploy"]["id"],
            "verification": history["Verify"]["id"],
            "acceptance": history["Acceptor"]["report_id"],
        }
        return self.delivery.call("PUT", "/production-eligibility/" + issue["id"], receipts)

    def publish_eligibility(self, issue):
        self.record_eligibility(issue)
        definition = json.loads(issue["definition"])
        if definition.get("batch_placement") and not definition.get("managed_followup"):
            placement = self.core.call("PUT", "/batch-placements/" + issue["id"], {})
            detail = f"First flow complete - awaiting deployment. Batch {placement['batch']} revision {placement['revision']}."
        else:
            detail = issue["detail"]
        with self.db:
            self.db.execute("UPDATE issues SET detail=? WHERE id=?", (detail, issue["id"]))
            self.db.execute("INSERT OR IGNORE INTO published_eligibility VALUES(?)", (issue["id"],))

    @staticmethod
    def candidate_receipt(history):
        if "Implementer" in history:
            return resolve({"export":["Implementer","case.publish.v1"],"field":"id"}, history)
        return resolve({"step":"Compile","field":"id"}, history)

    def settle_owner_deferred_utilities(self, batch):
        """Core detached a settled child, not its shared originating job."""
        proof = batch.get("proof", {})
        for dependency in proof.get("owner_deferred_utilities", {}).values():
            decision = next((entry for entry in proof.get("owner_test_exceptions", {}).values()
                if entry.get("binding", {}).get("batch") == batch.get("id")
                and entry["binding"].get("source") == proof.get("source")
                and entry["binding"].get("member") == dependency.get("issue")
                and entry["binding"].get("criterion") == dependency.get("assertion")), None)
            if not decision or not dependency.get("case"):
                continue
            with self.db:
                self.db.execute("""UPDATE issues SET state='deferred',detail=? WHERE id=?
                    AND state='waiting' AND stage='Mediator'
                    AND job=(SELECT job FROM issues WHERE id=?)""",
                    (encode({"owner_test_exception":decision["receipt"], "batch":batch["id"],
                        "status":"owner-assumed-unproven", "reason":"Utility follow-up retained outside this batch."}),
                     dependency["case"], dependency["issue"]))

    def advance_production(self):
        batch = self.delivery.call("PUT", "/production-batch-queue")
        self.batch_uses_disposable = bool(batch and (
            batch["stage"] in ("migration-baselines","planning-migration","migration-source","disposable-readiness","planning-review","prepare","disposable-runtime","verify","combined-accepting","acceptance-testing","planning-disposable-repair")
            or batch["stage"] == "cancelled-publication"
            or (batch.get("proof", {}).get("cancelled_publication") or {}).get("held")
            or (batch.get("proof", {}).get("cancelled_preparation") or {}).get("held")))
        if not batch:
            return
        self.settle_owner_deferred_utilities(batch)
        if decision:=batch.get("decision"):
            active = self.definition.get("batch_route")
            pinned = batch["request"]["definition"]
            route = next((item for item in (active, *batch_definitions()) if item and digest(item) == pinned), None)
            if route is None:
                raise ValueError("the admitted batch requires its pinned delivery definition")
            if decision["step"] == "migration_mediation":
                node = MIGRATION_MEDIATOR
            else:
                node = PROGRAM_ACCEPTOR if decision.get("programs") else route[decision["step"]]
            migration_conflict = (decision["step"] == "repair" and batch["request"].get("workflow_version") == 4
                                  and decision["prior"]["result"].get("migration_collision"))
            if migration_conflict:
                node = {**route["migrator"], "instruction":route["repair"]["instruction"] + (
                    " Repair the colliding migration catalog or SQL only. The conflict receipt names each"
                    " member's original migration and SHA-256, and the observed starting catalogs. Preserve"
                    " any already applied slot and SQL bytes. Renumber only unapplied steps. Preserve both members' data"
                    " intent and require independent review plus separate rehearsals from the observed starts."
                    " If the data mapping is ambiguous, report blocked with the decision needed.")}
            members=[{"issue":m["issue"],"publication":m["publication_receipt"],
                      "disposable_acceptance":m["disposable_acceptance"]} for m in batch["members"]]
            context={"batch":batch["id"],"stage":decision["step"],"evidence":[],
                     "revision":batch["request"]["revision"],"prior":{"id":decision["prior"]["id"]},
                     "members":members,"source":batch["proof"].get("source"),
                     "previous":batch["proof"].get("previous"),"instruction":node["instruction"]}
            if batch["request"].get("workflow_version") in (2,3,4):
                context["batch_evidence"] = decision["evidence"]
                conflict = decision["prior"].get("result") or {}
                if decision["step"] == "repair" and conflict.get("kind") == "conflict" and isinstance(conflict.get("files"), dict):
                    context["repair_contract"] = {
                        "schema":"ascin.composition-repair.v1", "kind":"conflict",
                        "checkpoint":conflict["checkpoint"], "delta":conflict["delta"],
                        "paths":conflict["paths"], "budgets":conflict["budgets"],
                        "resolution_fields":["checkpoint", "blobs", "edits"],
                        "range_units":"UTF-8 bytes, exclusive end, immutable marked blob",
                    }
                    context["instruction"] = (
                        "The succeeded executor retained kind=conflict; it did not produce a completed candidate. "
                        "Inspect the supplied conflict receipt. Your source pin is its exact checkpoint. "
                        "Use source.read.v1 with path, exact blob, offset and length for bounded sections; "
                        "side may select base, current or incoming with that side's exact blob. Read enough "
                        "surrounding context to preserve all member intent. Export one artifact.put.v1 JSON "
                        "resolution with checkpoint, blobs mapping every affected path to its marked blob, "
                        "and edits mapping exactly those paths to ascending nonoverlapping start/end/text "
                        "replacements against immutable checkpoint bytes. Observe repair_contract budgets. "
                        "Include the conflict inspection and settled resolution artifact in case.report evidence. "
                        "Report blocked with the precise denied read or unresolved limit when repair cannot proceed. "
                        "Flow must consume the resolution and produce a candidate before independent review; "
                        "all frozen member acceptance obligations remain due."
                    )
                    if migration_conflict:
                        context["instruction"] += node["instruction"][len(route["repair"]["instruction"]):]
                context["instruction"] += " Read the complete prior receipt with receipt.inspect.v1 before deciding."
                if "mediator" in node["role"]:
                    context["instruction"] += (
                        " Check reviewed/owner-test-exceptions with case.record.read.v1 before escalating"
                        " an unsupported test. Core must validate any remembered exception; never assume a test passed.")

                if batch.get("proof", {}).get("owner_test_exceptions"):
                    context["instruction"] += (
                        " Core has applied exact authenticated owner test-scope exceptions."
                        " Use the effective member assertion lists and owner_assumed references in batch_evidence."
                        " Preserve every remaining criterion. Do not request tools or proof for an excluded criterion,"
                        " and do not describe it as passed. It remains owner-assumed and unproven.")

                if decision["step"] == "plan_checks" and "production_observation_reads" in (decision["prior"].get("result") or {}):
                    context["instruction"] += (
                        " Include production_observations keyed by each frozen issue. For each, declare a "
                        "behavioral GET with path, field (list of keys) and equals, using the composition "
                        "receipt's production_observation_reads catalog. Production Acceptor runs these "
                        "after installation. Record the check to perform here.")
                if any(member.get("batch_acceptance") for member in batch["members"]):
                    if decision["step"] == "plan_checks":
                        if decision["evidence"].get("program_readiness_failure"):
                            context["instruction"] += (
                                " Inspect the program_readiness_failure receipt before replacing the plan. "
                                "Keep each approved assertion and use only the enrolled operations. "
                                "If an observation still needs enrollment, record the missing capability and affected member.")
                        context["instruction"] += (
                            " Use the combined recipe's programs array for every member whose approved "
                            "assertions need to run as a program. Include a member there even when Tester "
                            "left its program to Batch Test Acceptor. The installed runner will bind it to "
                            "the reviewed target; the assertions must still pass before publication. "
                            "Use scenarios instead only for members with runnable declarative steps. "
                            "Each scenario supplies the exact assertion IDs and enrolled actions from the "
                            "composition receipt, with arguments, field and equals. Arguments may refer "
                            'to an earlier enrolled output using {"from":"earlier-step","field":"value"}. '
                            "List any enrolled observation actions and utilities needed by programs in "
                            "program_actions and program_utilities, respectively. Declare per-member program_requirements "
                            "in the combined recipe for late-authored or legacy programs. Preserve Tester declarations exactly. "
                            "Keep the deterministic combined steps. For a one-member batch these can "
                            "bind the serving release with hub.field.v1; the member's behavior still "
                            "needs its installed acceptance receipts. "
                            "If an approved assertion needs a new test tool, including setup or observations on the assigned "
                            "isolated disposable, report blocked with this JSON detail shape: "
                            '{"utility":"utility.compare-observation.v1","issue":"member issue",'
                            '"assertion":"approved assertion ID","purpose":"inputs and expected comparison"}. '
                            "For a broken enrolled utility, use a fresh versioned utility ID and add repairs with the original ID. "
                            "The repair edits its existing utilities/<original ID>/ directory, preserves its scalar contract "
                            "and enrolls the new ID beside the old one. "
                            "Use the activated revisions in batch_evidence.utility_requests for dependencies "
                            "already declared by Tester. "
                            "For a tool shared by members, add dependencies as [{issue,assertions:[approved IDs]}], including the origin assertion. "
                            "Select every required frozen member explicitly; purpose prose grants no extra access. "
                            "Keep purpose within 1024 UTF-8 bytes and longer details in the case record. Use exactly one request and cite the composition inspection and any partial "
                            "recipe artifact. Flow will open the utility case and resume this plan after "
                            "enrollment. The utility child can author a disposable program and reviewed API requirements using "
                            "utilities/README.md. The generic guest transport supplies scoped identities and "
                            "executes those operations. For log evidence use exact event, role or assignment filters and follow next_cursor with a fresh call ID on each page. The log receipt lists the page and operation budgets.")
                    elif decision["step"] == "review":
                        context["instruction"] += " Check the deferred plans and enrolled scenario actions against the exact combined recipe."
                    elif decision["step"] == "accept_combined":
                        context["instruction"] += (
                            " Independently check every deferred assertion and its settled receipts under member_results."
                            " Require the reviewed recipe and exact installed target for each."
                            " If an approved assertion needs a new test tool for disposable setup, data collection or computation,"
                            " report blocked with JSON utility_requests"
                            " containing exactly one object with utility, issue, assertion and purpose (at most 1024 UTF-8 bytes)."
                            " For a broken enrolled utility, choose a fresh utility ID and add repairs with the original ID."
                            " For shared tools add dependencies as [{issue,assertions:[approved IDs]}], including the origin assertion."
                            " Name the exact approved assertion and inspect the verification receipt."
                            " Flow retains this batch and evidence and returns through planning and independent review"
                            " after the linked utility is reviewed, signed, registered and activated."
                            " The reviewed disposable tool can declare the API operations and temporary test identities it needs.")
                if decision["step"] == "migrator":
                    if batch["proof"].get("utility_acceptance_return"):
                        context["instruction"] += (
                            " The candidate is frozen. Revalidate its existing migration paths against the current "
                            "disposable baseline and the retained production baseline.")
                    context["instruction"] += (
                        " Use the prior receipt for both starting releases. Inspect the composed source receipt too."
                        " Use the exact migration IDs in the candidate and name the paths from both starting releases."
                    )
                    if decision["prior"]["result"].get("migration_review"):
                        context["instruction"] += (
                            " If migration_review lists a collision, include member_intents mapping every"
                            ' migration-changing issue to {"scripts":["retained-or-reconciled.vN"],'
                            '"preserve":"expected preserved data and behavior"}. Inspect both starting catalogs.'
                            " To append several new versions, migration_package may instead contain from_schema"
                            " and ids (an ordered list of lowercase migration names with no version suffix)."
                            ' Export one JSON array artifact with matching {"id":"name","sql":"SQL body;"} entries.'
                            " Flow appends the scripts and runs independent review and both rehearsals."
                        )
                if decision["step"] == "test_deployer":
                    context["instruction"] += (
                        " A mechanical retry uses the booked disposable target and retained plan."
                        " For an actionable failed combined source suite, report blocked or failed with JSON"
                        ' detail {"action":"repair","operation":"failed Prepare receipt",'
                        '"suite":"failed coordination.check.v1 receipt","role":"Coder",'
                        '"members":["affected frozen issue"],"diagnostics":"exact failure and correction needed"}.'
                        " role may be Tester, Coder, Migrator or Deployer. Inspect the failed operation first. "
                        "The readable exact failed suite receipts are listed in batch_evidence.disposable_suite_failures."
                        " Flow opens a linked successor on the exact combined source with independent tests and review."
                        " A replacement needs new batch placement and approval; this frozen attempt stays rejected."
                        " Pending or uncertain target writes require reconciliation of the original operation."
                    )
                if decision["step"] == "installer":
                    context["instruction"] += (
                        " For a mechanical retry that preserves writes, report passed with JSON detail"
                        ' keys action ("retry-recovery"), operation (the failed recovery receipt ID),'
                        " previous_generation (the approved baseline generation), preserve_writes (true), and reason."
                        " The executor will reconcile that same signed transaction before any retry."
                        " If a data decision or more authority is required, identify the specific owner decision."
                    )
            else:
                context["prior"] = decision["prior"]
            body = {"issue":decision["prior"]["id"],"definition":digest(route),"parent":decision.get("parent"),
                    "role":node["role"],"worker":node["worker"],"instructions":encode(context),"evidence":[]}
            if node["role"] == "batch-implementer.flow.v2":
                from role_context import BATCH_IMPLEMENTER_BRIEF
                body["brief_revision"] = BATCH_IMPLEMENTER_BRIEF
            if decision["step"] == "migration_mediation":
                from role_context import BATCH_MEDIATOR_BRIEF, BATCH_MEDIATOR_PURPOSE
                body["brief_revision"] = BATCH_MEDIATOR_BRIEF
                context["instruction"] = BATCH_MEDIATOR_PURPOSE
            context["assignment"] = decision["occurrence"]
            context["required_references"] = [decision["prior"]["id"]]
            body["instructions"] = encode(context)
            if decision["step"] == "repair" or (decision["step"] == "migrator"
                    and decision["prior"]["result"].get("migration_review")):
                body["mediate_blocked"] = True
            # Reuse the admission-only context envelope used by individual cases.
            # The provider sees only the task and the sealed case-record catalog.
            ident = decision["occurrence"]
            body["individual_context"] = context
            body["instructions"] = encode({
                "job": "work-" + ident,
                "task": "Batch " + decision["step"] + ": read the pinned catalog with "
                        "case.record.read.v1, then the task view and relevant input references. "
                        "Read individual member evidence and programs only as needed. "
                        "Follow the exact stage instruction and report contract.",
                "context": {"section": "reviewed/assignment-" + ident + "/catalog", "revision": 1},
            })
            path = "/occurrences/" + ident
            try:
                self.core.call("PUT", path, body)
            except HTTPError as error:
                # Already admitted legacy occurrences must replay their exact original
                # request, not be converted or re-admitted with different instructions.
                if error.code != 409 or error.read().decode() != "occurrence ID already has a different request":
                    raise
                legacy = {k: v for k, v in body.items() if k != "individual_context"}
                inline = context.copy()
                legacy["instructions"] = encode(inline)
                if len(legacy["instructions"].encode()) > 4096 and "batch_evidence" in inline:
                    legacy["handoff_overflow"] = inline.copy()
                    inline.pop("batch_evidence")
                    inline.pop("members")
                    inline["handoff_overflow"] = ident
                    inline["instruction"] += " Read the handoff_overflow occurrence via receipt.inspect.v1 before deciding."
                    legacy["instructions"] = encode(inline)
                self.core.call("PUT", path, legacy)
            return
        if batch["stage"] != "accepting":
            return
        for member in batch["members"]:
            held=batch["proof"].get("acceptances",{}).get(member["issue"])
            issue = self.db.execute("SELECT * FROM issues WHERE id=?", (member["issue"],)).fetchone()
            if not issue:
                continue
            spec = json.loads(issue["definition"])
            if held:
                if (batch.get("request",{}).get("batch_job")
                        and held["report"]["outcome"] in ("blocked","mediate")
                        and member["issue"] not in batch["proof"].get("acceptance_retries",{})):
                    self.mediate_production(batch,issue,spec,member,held)
                continue
            node = spec["steps"]["AcceptProduction"]
            production = batch["proof"]["production"]
            context = {"issue":issue["id"], "request":issue["request"], "stage":"AcceptProduction",
                       "instruction":node["instruction"], "production":production,
                       "disposable_acceptance":member["disposable_acceptance"]}
            body = {"issue":issue["id"], "definition":member["definition"], "parent":member["production_parent"],
                    "role":node["role"], "worker":node["worker"], "instructions":encode(context),
                    "evidence":[], "required_grants":[]}
            if "brief_revision" in node:
                body["brief_revision"] = node["brief_revision"]
            if batch.get("request",{}).get("batch_job"):
                body["mediate_blocked"]=not bool(member.get("acceptance_addendum"))
            if member.get("acceptance_addendum"):
                context["case_addendum"]=member["acceptance_addendum"]
                body["instructions"]=encode(context)
            try:
                self.core.call("PUT", "/occurrences/" + member["production_occurrence"], body)
            except HTTPError as error:
                if error.code == 409 and error.read(512).decode(errors="replace") == "issue owner continuation required":
                    continue
                raise

    def mediate_production(self,batch,issue,spec,member,held):
        if not spec.get("mediate") or not held.get("occurrence"):
            return
        node=spec["steps"][spec["mediate"]]
        if self.mediator_logging_managed:
            self.refresh_mediator_logging()
        parent=self.core.call("GET","/occurrences/"+held["occurrence"])
        if parent.get("awaiting_owner"):
            return
        key="occ-batch-med-"+digest([batch["id"],held["occurrence"]])[:32]
        context={"batch":batch["id"],"stage":spec["mediate"],"request":issue["request"],
                 "instruction":node["instruction"],"production_blocker":held["report"]}
        body={"issue":issue["id"],"definition":member["definition"],"parent":held["occurrence"],
              "role":node["role"],"worker":node["worker"],"instructions":encode(context),"evidence":[]}
        if "brief_revision" in node:
            body["brief_revision"]=node["brief_revision"]
        result=self.core.call("PUT","/occurrences/"+key,body)
        report=result.get("report") or {}
        if report.get("outcome")=="passed":
            try:
                self.delivery.call("PUT",f"/production-batches/{batch['id']}/acceptance/{issue['id']}/{key}",{"parent":key})
            except HTTPError as error:
                if 400 <= error.code < 500:
                    with self.db:
                        self.mediation_observation(key, "flow-terminal", "rejected",
                                                   stage_before=spec["mediate"], state_after="held",
                                                   diagnostic=f"Production acceptance retry declined (HTTP {error.code})")
                raise
        elif result.get("awaiting_owner"):
            with self.db:
                self.queue_scope_notice(issue["id"], result)

    def disposable_owner(self):
        row=self.db.execute("""SELECT i.id FROM issues i
            WHERE i.state IN ('running','waiting')
              AND i.stage IN ('InspectMigration','Migrator','RehearseMigration','Deploy','Verify','Acceptor','Deployer','Mediator')
              AND EXISTS(SELECT 1 FROM steps d WHERE d.issue=i.id AND d.stage IN ('InspectMigration','Deploy')
                AND d.position>coalesce((SELECT max(a.position) FROM steps a WHERE a.issue=i.id
                    AND a.stage='Acceptor' AND json_extract(a.result,'$.report.outcome') IN ('passed','failed')), -1))
            ORDER BY i.rowid LIMIT 1""").fetchone()
        return row["id"] if row else None

    def tick(self):
        if self.thread_delivery or self.acceptance_delivery:
            notice_delivery.tick(self)
            self.publish_owner_notice()
        owns_disposable=self.definition.get("batch_placement") and self.disposable_owner()
        if not owns_disposable and not self.definition.get("handoff_rehearsal") and (self.definition.get("batch_placement")
                or self.definition["steps"].get("Acceptor", {}).get("passed") == "$production-eligible"):
            try:
                self.advance_production()
            except (ValueError, HTTPError, URLError, TimeoutError, ConnectionError) as error:
                print(f"Production batch progress paused: {error}", file=sys.stderr, flush=True)
        if self.definition.get("batch_placement") and not self.definition.get("handoff_rehearsal"):
            try:
                self.core.call("PUT","/batch-followup-queue")
            except HTTPError as error:
                if error.code != 404:
                    print(f"Managed batch follow-up paused: {error}",file=sys.stderr,flush=True)
        issue=self.db.execute("""SELECT * FROM issues i WHERE state IN ('running','waiting')
            OR (state='eligible' AND NOT EXISTS(SELECT 1 FROM published_eligibility e WHERE e.issue=i.id))
            ORDER BY touched,rowid LIMIT 1""").fetchone()
        if not issue:
            return
        with self.db:
            self.db.execute("UPDATE issues SET touched=(SELECT max(touched)+1 FROM issues) WHERE id=?",(issue["id"],))
        if issue["stage"] in ("InspectMigration", "RehearseMigration", "Deploy") and self.definition.get("batch_placement"):
            if self.batch_uses_disposable or (owns_disposable and owns_disposable != issue["id"]):
                return
        try:
            if issue["state"] == "eligible":
                self.publish_eligibility(issue)
            elif issue["stage"] == "EnrollUtility":
                self.enroll_utility(issue)
            else:
                self.advance(issue)
        except (KeyError, ValueError) as error:
            self.block(issue,str(error))
        except HTTPError as error:
            reason = error.read(512).decode(errors="replace")
            if error.code >= 500:
                raise
            if error.code == 403 or (error.code == 409 and reason in ("issue owner continuation required","required exact grant pending")):
                state = "waiting"
            else:
                state = "blocked"
            if issue["state"] == "eligible" and state == "waiting":
                state = "eligible"
            with self.db:
                self.db.execute("UPDATE issues SET state=?,detail=? WHERE id=?",(state,reason,issue["id"]))

    def enroll_utility(self, issue):
        from utility_enrollment import EnrollmentUnavailable
        try:
            implementation = self.utility_enrollment.advance(issue["id"]) if self.utility_enrollment else None
        except EnrollmentUnavailable as error:
            with self.db:
                self.db.execute("UPDATE issues SET state='waiting',detail=? WHERE id=?",(str(error),issue["id"]))
            return
        if implementation:
            state, detail = "accepted", "Enrolled utility revision " + implementation["revision"]
        elif self.utility_enrollment:
            state, detail = "waiting", "Publishing and independently validating the reviewed utility"
        else:
            state, detail = "blocked", "Utility enrollment is not configured. Configure the independent approval service before resuming this child."
        with self.db:
            self.db.execute("UPDATE issues SET state=?,detail=? WHERE id=?", (state,detail,issue["id"]))

    def authorize_disposable(self, issue, spec, stage, ident, body):
        if not spec.get("automatic_disposable") or stage not in ("Implementer", "Deploy", "RehearsalTamper"):
            return
        if self.disposable_approver is None:
            raise ValueError("automatic disposable approval is not configured")
        if stage == "Implementer":
            grant, = body["required_grants"]
            inputs = grant["input"]
            if (body["worker"] != "flow-implementer" or grant["tool"] != "case.publish.v1"
                    or set(inputs) != {"check", "preflight"} or not all(inputs.values())):
                raise ValueError("disposable publication requires exact review and build receipts")
            scope = {"recipient": "flow-implementer", "tool": "case.publish.v1", "input": inputs}
        else:
            if body["tool"] != "maintenance.deploy.v1" or body["job"] != "flow-deployment":
                raise ValueError("automatic approval is limited to the enrolled disposable job")
            if not body["input"]["publication"].get("artifact_sha256"):
                raise ValueError("disposable delivery requires the retained reviewed build")
            scope = {"recipient": "flow-native-delivery", "job": "flow-deployment",
                     "tool": body["tool"], "input": body["input"]}
        key = "disposable-" + digest([issue["id"], ident, scope])[:40]
        self.disposable_approver.call("PUT", "/grants/" + key, {**scope, "single_use": True})

    def advance(self, issue):
        spec=json.loads(issue["definition"])
        stage=issue["stage"]
        node=spec["steps"][stage]
        checks_enabled = spec.get("installed_checks") is True
        selective_evidence = (stage in ("Coder", "Reviewer")
                              and node.get("role") == f"{stage.lower()}.flow.v1"
                              and "operation" not in node)
        batch_plans = checks_enabled and spec.get("batch_acceptance_plans") and spec.get("batch_placement")
        managed_migration = checks_enabled and spec.get("migration_packages") and not spec.get("rehearsal_case")
        scratch_case = issue["id"] == SCRATCH_CLEANUP_ISSUE and not checks_enabled
        mediator = spec.get("mediate")
        if stage == mediator and self.mediator_logging_managed:
            self.refresh_mediator_logging()
        mediate_blocked = spec.get("mediate_blocked") and mediator and stage != mediator
        if node.get("operation") == "maintenance.promote.v1":
            saved = self.db.execute("SELECT 1 FROM steps WHERE issue=? AND position=?",
                                    (issue["id"], issue["position"])).fetchone()
            if saved:
                self.block(issue, "legacy promotion may have dispatched; reconcile its original receipt")
            else:
                with self.db:
                    self.db.execute("UPDATE issues SET state='eligible',stage='Acceptor' WHERE id=?", (issue["id"],))
            return
        ident="occ-"+digest([issue["id"],issue["position"]])[:36]
        current = self.db.execute("SELECT result FROM steps WHERE issue=? AND position=?",
                                  (issue["id"], issue["position"])).fetchone()
        if issue["state"] == "waiting":
            # Waiting owner gates have a settled receipt and no dispatch to observe cancellation.
            waiting_id = json.loads(current["result"])["id"] if current and current["result"] else issue["parent"]
            if waiting_id and self.core.call("GET", "/occurrences/" + waiting_id).get("case_cancelled"):
                with self.db:
                    self.db.execute("UPDATE issues SET state='cancelled',detail=? WHERE id=?",
                                    ("Case cancelled by the owner", issue["id"]))
                return
        if current and current["result"]:
            pending = json.loads(current["result"])
            if pending.get("scope_change_gate"):
                self.settle_scope_change(issue, pending)
            return
        history = [json.loads(r[0]) for r in self.db.execute(
            "SELECT result FROM steps WHERE issue=? AND position<? AND result IS NOT NULL ORDER BY position",
            (issue["id"], issue["position"]))]
        # Older workers accepted free-text failure reports. Reconcile those holds
        # before polling or submitting a revised publication as well as at rework.
        if checks_enabled and stage == "Deploy":
            recovered_failures = set()
            for index in range(len(history) - 1, -1, -1):
                prior = history[index]
                if prior["stage"] != "Deployer" or prior["report"]["outcome"] != "failed":
                    continue
                failure = next((entry for entry in reversed(history[:index])
                                if entry["stage"] in ("Deploy", "Verify", "RehearsalTamper")), {})
                if failure.get("id") in recovered_failures:
                    continue
                recovered_failures.add(failure.get("id"))
                binding = failure.get("deployment_failure", {}).get("reservation")
                if binding and not self.reset_failed_disposable(issue, failure, binding, prior):
                    return
        previous = history[-1] if history else {}
        waiting = next((entry for entry in reversed(history) if entry["stage"] != mediator), {})
        batch_gap = (batch_plans and stage == mediator and waiting.get("stage") == "Tester"
                     and waiting["report"]["outcome"] == "mediate"
                     and any(entry.get("installed_baseline") for entry in history))
        revision = None
        if stage == mediator:
            last_proposal = next((entry for entry in reversed(history) if not entry.get("mediation_route_error")), {})
            if last_proposal.get("scope_change_decision", {}).get("choice") == "request_revision":
                revision = last_proposal["scope_change_gate"]
        halt = previous.get("halt") if stage == mediator else None
        if previous.get("report_only_halt") and previous["id"] == issue["parent"]:
            # The owner can record a disposition. Core keeps the stopped operation paused.
            receipt = self.core.call("GET", "/occurrences/" + issue["parent"])
            if receipt.get("case_cancelled"):
                with self.db:
                    self.db.execute("UPDATE issues SET state='cancelled',detail=? WHERE id=?",
                                    ("Case cancelled by the owner", issue["id"]))
                return
            if receipt["awaiting_owner"]:
                return
            with self.db:
                if receipt["continuation"]:
                    self.db.execute("INSERT OR IGNORE INTO case_decisions VALUES(?,?,?,?)",
                                    (issue["id"],issue["parent"],issue["position"],receipt["continuation"]))
                self.db.execute("UPDATE issues SET state='blocked',detail=? WHERE id=?",
                                ("Provider halt disposition recorded. Review is required before proceeding.",
                                 issue["id"]))
            return
        if (len(history) >= 2 and history[-1]["stage"] == mediator
                and (history[-1].get("mediation_route", {}).get("next_stage") == stage
                     or history[-2].get("mediation_resume", history[-2]["stage"]) == stage)):
            # A stage still blocked after mediation needs an owner decision.
            mediate_blocked = False
        saved=self.db.execute("SELECT input FROM steps WHERE issue=? AND position=?",(issue["id"],issue["position"])).fetchone()
        if node.get("compile") and node.get("case_facts"):
            self.block(issue, "case facts require a role or registered operation stage")
            return
        if node.get("compile"):
            self.compile_candidate(issue, node, ident, history)
            return
        if saved:
            body=json.loads(saved[0])
            mediate_blocked = body.get("mediate_blocked", False)
        else:
            try:
                fact_pins = case_facts.pin(self.core, issue, spec, node, history)
            except ValueError as error:
                self.block(issue, str(error))
                return
            # Keep only the most recent report for each stage in the prompt. Full history stays in SQLite.
            latest = {r["stage"]: r for r in history}
            latest = {r["stage"]: r for r in history if latest[r["stage"]] is r}
            evidence={e["id"]:e for r in latest.values() for e in r.get("exports",[])}
            for entry in (() if selective_evidence else history):
                for export in entry.get("exports", []):
                    if export["tool"] == "case.check.v1" or (
                            entry["stage"] == "Tester" and export["tool"] == "artifact.put.v1"):
                        evidence.setdefault(export["id"], export)
            for entry in latest.values():
                if report := entry.get("report_id"):
                    evidence[report] = {"id":report,"tool":"case.report.v1"}
            context={"issue":issue["id"],"request":issue["request"],"stage":stage,"instruction":node["instruction"],
                     "history":{key:{"outcome":r["report"]["outcome"],"detail":r["report"]["detail"],
                                     **({"receipt":r["report_id"]} if r.get("report_id") else {})}
                                for key,r in latest.items()}}
            context["assignment"] = ident
            if issue["parent"]:
                context["continuation_delta"] = {
                    "checkpoint": issue["parent"], "position": issue["position"],
                    "report": history[-1].get("report_id") if history else None,
                }
            if halt:
                context["unexpected_halt"] = halt
                if halt["kind"] == "provider":
                    evidence[previous["id"]] = {"id":previous["id"], "tool":"agent.provision.v1"}
                    context["instruction"] = (
                        "Review the provider halt for disposition only. Refer to the failed occurrence and "
                        "saved case evidence. Record the provider review needed or the decision the owner "
                        "must make about disposition. Leave the stopped work paused. "
                        "Use case.report.v1 with blocked or clarification and cite the receipt inspections."
                    )
                else:
                    context["instruction"] += (
                        " Resolve the unexpected halt using the pinned route. Check the exact failed "
                        "prerequisite and retained evidence. For a broken independent fixture, route "
                        "correction to Tester with the retained patch and existing review requirements. "
                        "Request clarification when a decision exceeds the case's authority."
                    )
            recovery = None
            if spec.get("repeat_blockers") and not (halt and halt["kind"] == "provider") and "operation" not in node:
                context["instruction"] += (
                    " For a known unresolved failure, include a blocker object in the report's JSON detail "
                    'with operation, prerequisite, and recovery. Use stable lowercase identifiers, such as '
                    '{"blocker":{"operation":"case.check.v1","prerequisite":"expected-count",'
                    '"recovery":"correct-count"},"finding":"plain diagnostic"}. '
                    "Use the same identifiers for the same facts after a correction, and a new identifier "
                    "when the failing prerequisite or attempted action changes. Include a schema, release or "
                    "source pin in the prerequisite when the failure depends on that identity. Keep receipt IDs "
                    "in the evidence array. Use mediate for an unresolved interpretation."
                )
                if stage != mediator and (recovery := recovery_for(history, mediator)):
                    context["recovery"] = recovery
                    context["instruction"] += " Attempt the correction identified in recovery and retain the result."
            deployment_failure = None
            if stage in ("Deployer", "Coder"):
                attempt = next((entry for entry in reversed(history)
                                if entry["stage"] in ("Deploy", "Verify", "RehearsalTamper")), None)
                failed_suite = (attempt or {}).get("deployment_failure", {}).get("release_check")
                if (attempt and (stage == "Deployer" or (failed_suite and latest.get("Deployer")))
                        and attempt["report"]["outcome"] == "failed"
                        and (checks_enabled or "publication_receipt" in spec["steps"]["Deploy"].get("input", {}))):
                    deployment_failure = attempt["id"]
                    context["deployment_recovery"] = {
                        "receipt": deployment_failure,
                        "tool": spec["steps"][attempt["stage"]]["operation"],
                    }
                    if attempt["stage"] == "Verify":
                        context["deployment_recovery"]["deployment"] = latest["Deploy"]["id"]
                    if failed_suite:
                        context["deployment_recovery"]["release_check"] = failed_suite
                        context["instruction"] += (
                            " Read deployment_recovery.release_check with receipt.inspect.v1. Its result.output"
                            " contains the bounded release worker log from the reviewed candidate.")
                    if attempt.get("deployment_failure"):
                        context["deployment_recovery"]["target_evidence"] = True
                    if stage == "Deployer":
                        context["instruction"] += (
                            " Inspect deployment_recovery.receipt with receipt.inspect.v1 and include that inspection"
                            " in your report evidence. For a failed Verify also inspect deployment_recovery.deployment."
                            " Use the target evidence and the resolved prerequisite to decide whether the same build"
                            " can proceed. If activation is uncertain, request reconciliation or a specific owner"
                            " decision when it requires additional authority. Flow owns dispatch."
                        )
                    if stage == "Deployer" and attempt.get("deployment_failure", {}).get("reservation"):
                        context["instruction"] += (
                            ' For a reconciled failure that cannot be retried, report failed with JSON detail '
                            '{"disposition":"terminal","reason":"explain the reconciled outcome"}. '
                            "Flow will verify reset on the original reservation before rework.")
            route_state = routes.read(self.db, issue["id"]) if spec.get("route_overrides") else None
            route_step = routes.pending(self.db, issue, state=route_state) if route_state else None
            if route_step and route_step["entry"]["stage"] == stage:
                context["route_work"] = route_step["entry"]
                context["selected_route"] = {key: route_state["active"][key]
                                             for key in ("revision", "action_receipt", "proposer")}
                context["instruction"] += " Complete route_work using its authorized receipt references."
                for reference in route_step["entry"]["evidence"]:
                    evidence.setdefault(reference, {"id":reference,"tool":routing_receipts(history)[reference]})
            route_contract = None
            if (spec.get("route_overrides") and spec.get("mediation_routes")
                    and not (halt and halt["kind"] == "provider")):
                _, destinations = routing_destinations(spec, history)
                route_contract = routes.contract(self.db, issue, spec, history, destinations, applied_scope(history))
                if route_contract:
                    context["routing_contract"] = route_contract
                    context["instruction"] += (
                        " On a normal outcome report the result; Flow follows the pinned route."
                        " To change the route, call case.route.v1 before case.report.v1 using routing_contract."
                        " Propose only remaining steps against its current revision. Completed and admitted steps"
                        " are immutable. Keep routing fields out of report prose. Scope changes require Mediator"
                        " and the owner decision. Each receiving role gets its own work and receipt references. "
                        "For a corrected regression, use regression_replacement with exact previous and replacement artifact "
                        "references, baseline receipt and reason from regression_replacement_candidates. The replacement "
                        "must fail on the same pinned base in one Tester assignment; owner approval binds the exact proposal.")
            routing = history[-1].get("mediation_route") if history else None
            if routing and not routing.get("route_override") and routing["next_stage"] == stage:
                context["mediation_route"] = routing
                for reference in routing["evidence"]:
                    evidence.setdefault(reference["id"], reference)
                context["instruction"] += " Complete the work in mediation_route and keep the agreed acceptance criteria."
                if routing.get("work_kind") == "verify_unchanged":
                    context["instruction"] += (
                        " Verify the retained candidate and reuse the saved test recipe when its inputs still match.")
                if routing.get("work_kind") == "coverage_only":
                    context["instruction"] += (
                        " Export passing supplemental source coverage on the retained candidate."
                        " Independent Reviewer will check the supplemental coverage.")
            if scope := applied_scope(history):
                context["applied_scope"] = scope
                context["instruction"] += (
                    " Apply the owner-approved criteria and outstanding checks in applied_scope."
                    " Preserve the case's source, existing evidence, and pinned acceptance gates.")
            if stage == mediator and spec.get("mediation_routes") and not (halt and halt["kind"] == "provider"):
                context["scope_change_contract"] = routing_dispatch(spec, history, issue)
                context["instruction"] += (
                    " For a legacy route proposal, report passed with one JSON object using action scope_change and"
                    " the fields and allowed destinations in scope_change_contract. Include return_stage even"
                    " when null. Flow presents revised_criteria or outstanding_checks to the owner before"
                    " applying them. Ordinary evidence addenda and clarification retain their existing format.")
                if spec.get("route_overrides"):
                    context.pop("scope_change_contract", None)
                    context["instruction"] = context["instruction"].split(" For a legacy route proposal,")[0]
                if previous.get("mediation_route_error"):
                    context["mediation_route_error"] = previous["mediation_route_error"]
                    context["instruction"] += " Correct each named field and submit the proposal again."
                if revision:
                    context["scope_change_revision"] = revision
                    for reference in revision["proposal"]["evidence"]:
                        evidence.setdefault(reference["id"], reference)
                    context["instruction"] += " The owner requested revision of scope_change_revision. Submit a fresh proposal."
            review_approval = None
            if checks_enabled:
                review_approval = self.installed_context(stage, history, latest, context, evidence)
                if not review_approval and "batch_acceptance" not in context:
                    selected = next((r["installed_tester"] for r in reversed(history) if r.get("installed_tester")), {})
                    if recipe := selected.get("recipe"):
                        context["selected_recipe"] = recipe
                        evidence.setdefault(recipe["invocation"], {"id":recipe["invocation"], "tool":"artifact.put.v1"})
                if review_approval:
                    context["review_approval_ref"] = ident
                    context["instruction"] += (
                        " Read the pinned role brief and inspect review_approval_ref with receipt.inspect.v1."
                        " Its review_approval gives the exact approval fields and authorized inputs for this assignment."
                        " Put supporting receipts in report evidence.")
                    for prior in context["history"].values():
                        if "receipt" in prior:
                            prior.pop("detail", None)
                if managed_migration and stage == "Reviewer":
                    context["managed_migration_contract"] = migrations.VERSION
                if managed_migration and stage in ("Migrator", "Deployer", mediator):
                    inspection = latest.get("InspectMigration")
                    if inspection and inspection["report"]["outcome"] == "passed":
                        context["disposable_migration"] = {
                            "inspection":inspection["id"],"baseline":inspection["observed"]["baseline"],
                            "candidate":inspection["observed"]["candidate"]["commit"],
                            "paths":migrations.paths(inspection["observed"]["package"]) if
                            inspection["observed"]["changes_schema"] else {},
                        }
                        evidence[inspection["id"]] = {"id":inspection["id"], "tool":"maintenance.inspect-migration.v1"}
                    for migration_stage, tool in (("InspectMigration", "inspect"), ("RehearseMigration", "rehearse")):
                        failed = latest.get(migration_stage)
                        if failed and failed["report"]["outcome"] == "failed":
                            evidence[failed["id"]] = {"id":failed["id"],"tool":f"maintenance.{tool}-migration.v1"}
                tester_plan = batch_plans and stage == "Tester" and "batch_acceptance" not in context
                if tester_plan:
                    context["instruction"] += (
                        " When the failing baseline is saved, source work can proceed and installed proof belongs"
                        " on the combined build, author the complete plan in your first report. Flow carries the"
                        " plan and the saved failing baseline and active approved regression by reference directly to Coder."
                        " For this plan, report mediate only if you cannot determine a specific criterion or assertion"
                        " from the issue and available evidence. Describe that gap and preserve the baseline and"
                        " regression.")
                if batch_gap:
                    context["instruction"] += (
                        " Resolve the specific criterion or assertion Tester could not determine. Keep the"
                        " supported assertions in order. Flow carries the saved failing baseline and active approved"
                        " regression by reference. Flow follows the pinned return to Tester.")
                if tester_plan or batch_gap:
                    context["instruction"] += (
                        " For the complete plan, call case.report.v1 with outcome set to passed. Set detail to a"
                        " JSON string encoding an object whose sole top-level key is batch_acceptance. Include"
                        " exactly criterion, reason, and assertions inside it. Criterion and reason must be non-blank"
                        " text of at most 768 UTF-8 bytes each. Include one to eight distinct assertion IDs matching"
                        " [a-z][a-z0-9-]{0,39}. In evidence, cite only successful receipts from the current assignment."
                        " To cite earlier evidence, open the saved receipt with receipt.inspect.v1 and cite the"
                        " inspection receipt. Submit exceptional routing proposals separately using case.route.v1"
                        " when the assignment provides routing_contract. Keep all required assertions open until"
                        " Batch Test Acceptor.")
                if spec.get("rehearsal_case") and stage == "Tester":
                    context["required_fixture_recipe"] = rehearsal.RECIPE
                    context["instruction"] += " Use required_fixture_recipe for this disposable rehearsal."
                if history and history[-1].get("handoff_failure"):
                    context["handoff_failure"] = history[-1]["handoff_failure"]
            if scratch_case and stage == "Reviewer":
                context["instruction"] += (" Verify the installed disposable probe wiring, case and host scope,"
                                           " and the Test Acceptor's receipt access.")
            if scratch_case and stage == "Acceptor":
                verified = latest["Verify"]["observed"]
                context["scratch_probe"] = verified["scratch_probe"]
                context["installed_artifact_sha256"] = verified["artifact_sha256"]
                context["instruction"] += (
                    " Use receipt.inspect.v1 on the scratch_probe invocation and artifact.read.v1 on its"
                    " reference. Compare its case, verification and retained build SHA-256 to the installed"
                    " evidence. Evaluate the settled disposable build receipts, observed scratch removal and the"
                    " surviving neighbor, the post-cleanup build download and evidence reads, and the isolated"
                    " missing-evidence refusal. Independently retrieve the original patch and regression using"
                    " the references in the probe. Include your read of the probe receipt in a"
                    " passing report and stop at production eligibility."
                )
                context["scratch_verification"] = latest["Verify"]["id"]
            addenda = mediator_addenda(spec, history)
            if addenda:
                context["case_addenda"] = ([{"occurrence": item["occurrence"], "receipt": item["receipt"]}
                                            for item in addenda] if review_approval else addenda)
                for entry in addenda:
                    report = entry["receipt"]
                    evidence[report] = {"id":report,"tool":"case.report.v1"}
                mediation = context["history"][spec["mediate"]]
                if mediation["outcome"] == "passed" and not review_approval:
                    mediation["detail"] = "See the recorded case addenda."
            if stage in ("Repair", "Implementer") and "Compile" in latest:
                context["compile_receipt"] = latest["Compile"]["id"]
                context["compile_diagnostic"] = latest["Compile"]["report"]["detail"]
            if spec.get("batch_disposable_repair"):
                context["batch_disposable_repair"] = spec["batch_disposable_repair"]
                context["instruction"] += (
                    " Inspect the exact failed operation, source suite, specialist report and composition in"
                    " batch_disposable_repair.references. These receipts are explicitly available to this case."
                    " Reproduce on the pinned combined source, preserve the frozen members' requirements and"
                    " independently test and review the correction. A fresh batch placement and approval are required.")
            if spec.get("managed_followup"):
                context["managed_followup"] = spec["managed_followup"]
            if stage == "Batcher":
                context["accepted_member"] = self.record_eligibility(issue)
                context["open_batches"] = self.core.call("GET","/batch-placements/"+issue["id"])
            if stage == "Acceptor" and not checks_enabled and "Implementer" not in spec["steps"]:
                context["disposable_candidate"] = latest["Compile"]["observed"]
            if issue["parent"]:
                predecessor=self.core.call("GET","/occurrences/"+issue["parent"])
                if predecessor["awaiting_owner"]:
                    with self.db:
                        self.db.execute("UPDATE issues SET state='waiting', detail=? WHERE id=?",("owner decision required: "+context.get("compile_diagnostic", predecessor["report"]["detail"]),issue["id"]))
                        self.queue_scope_notice(issue["id"], predecessor)
                    return
                if predecessor["continuation"] and not previous.get("scope_change_gate"):
                    decision=predecessor["continuation"]
                    with self.db:
                        self.db.execute("INSERT OR IGNORE INTO case_decisions VALUES(?,?,?,?)",
                                        (issue["id"],issue["parent"],issue["position"],decision))
                    context["owner_decision"]=decision
            decisions=self.case_decisions(issue["id"])
            if decisions:
                context["case_owner_decisions"]=decisions
            if "operation" not in node:
                if route_contract:
                    references = [ref for ref in route_contract["receipts"] if ref in evidence]
                    route_contract["receipts"] = references
                    if references:
                        route_contract["example"]["steps"][0]["evidence"] = references[:1]
                    else:
                        route_contract.pop("example", None)
                test_evidence = None
                if selective_evidence:
                    test_evidence = selective_test_handoff(context, latest, evidence, review_approval)
                context["evidence"] = ([] if selective_evidence else
                                       [{"id": item["id"], "tool": item["tool"]} for item in evidence.values()]
                                       if review_approval else [item.copy() for item in evidence.values()])
                for item in context["evidence"]:
                    if item["tool"] == "case.check.v1" and isinstance(item.get("result"), dict):
                        item["result"] = {key:value for key,value in item["result"].items() if key != "output"}
                    elif item["tool"] in ("source.read.v1","artifact.read.v1") or len(encode(item.get("result")))>1200:
                        item.pop("result",None)
                if fact_pins:
                    context["case_fact_inputs"] = [{"section":fact["section"],"revision":fact["revision"]}
                                                    for fact in fact_pins]
                # Keep exact control inputs independent of the model-facing prompt.
                # Batch roles and unrecognized/custom roles retain their existing handoff.
                individual_context = None
                # Report-only provider dispositions cannot call case-record tools.
                # They retain their established restricted handoff and authority.
                if stage == "Mediator":
                    context["instruction"] += (
                        " Before escalating an unsupported test, read reviewed/owner-test-exceptions"
                        " and reviewed/owner-test-scope with case.record.read.v1 (omit revision for current policy)."
                        " Offer only the exact Core proposal for explicit owner responsibility; never approve it yourself.")
                if (stage in INDIVIDUAL_TASKS and node["role"] == f"{stage.lower()}.flow.v1"
                        and not (halt and halt["kind"] == "provider")):
                    individual_context = {key: value for key, value in context.items()
                                          if key not in ("issue", "request", "assignment", "history",
                                                         "evidence", "case_owner_decisions")}
                    # Deterministic operation observations are not case reports in the
                    # manifest. Retain their latest stage summaries separately, on demand.
                    operation_history = {
                        key: {"outcome": entry["report"]["outcome"],
                              "detail": entry["report"]["detail"], "receipt": entry["id"]}
                        for key, entry in latest.items() if "observed" in entry
                    }
                    if operation_history:
                        individual_context["operation_history"] = operation_history
                    # Owner continuations remain inspectable using the same exact
                    # receipt custody that the former overflow path supplied.
                    for decision in decisions:
                        evidence[decision["parent"]] = {"id":decision["parent"], "tool":"case.continuation"}
                    context = minimal_individual_handoff(ident, stage)
                    overflow = None
                else:
                    overflow = compact_handoff(context, history, evidence, occurrence=ident,
                                               selective_evidence=selective_evidence)
            if "operation" in node:
                # Inputs are resolved only from exported receipts of this issue.
                if checks_enabled and stage in ("Deploy", "RehearsalTamper"):
                    prepared = latest["Compile"]["observed"]["preparation"]
                    inputs = {"publication_receipt": prepared["candidate"]["build"],
                              "publication": {**prepared["candidate"], "installed_checks": prepared["checks"]}}
                    if managed_migration:
                        inspection = latest["InspectMigration"]
                        migration = {"inspection":inspection["id"]}
                        if inspection["observed"]["changes_schema"]:
                            migration["rehearsal"] = latest["RehearseMigration"]["id"]
                        inputs["publication"]["migration"] = migration
                    if stage == "RehearsalTamper":
                        inputs["publication"]["rehearsal_tamper"] = True
                else:
                    inputs = resolve(node["input"], latest)
                body = {"job": node["job"], "tool": node["operation"], "input": inputs}
            else:
                grants=resolve(node.get("required_grants",[]),latest)
                body={"issue":issue["id"],"definition":issue["digest"],"parent":issue["parent"],
                      "role":node["role"],"worker":node["worker"],"instructions":encode(context),
                      "evidence":list(evidence),"required_grants":grants}
                if spec.get("repeat_blockers"):
                    body["repeat_blockers"] = True
                    if recovery:
                        body["recovery_of"] = recovery["report"]
                if halt and halt["kind"] == "provider":
                    body["halted_occurrence"] = previous["id"]
                if deployment_failure:
                    body["deployment_failure"] = deployment_failure
                if individual_context is not None:
                    body["individual_context"] = individual_context
                if overflow:
                    body["handoff_overflow"] = overflow
                if "brief_revision" in node:
                    body["brief_revision"] = node["brief_revision"]
                if review_approval:
                    body["review_approval"] = review_approval
                if test_evidence is not None:
                    body["test_evidence"] = test_evidence
                if mediate_blocked:
                    body["mediate_blocked"] = True
            with self.db:
                self.db.execute("INSERT INTO steps VALUES(?,?,?,?,NULL)",(issue["id"],issue["position"],stage,encode(body)))
                self.db.execute("INSERT INTO case_fact_inputs VALUES(?,?,?,NULL)",
                                (issue["id"],issue["position"],encode(fact_pins)))
        if not saved or issue["state"] == "waiting":
            self.authorize_disposable(issue, spec, stage, ident, body)
        if "operation" in node:
            receipt=self.delivery.call("PUT","/invocations/"+ident,body)
            if receipt["state"] in ("queued","running","remote-queued","remote-running","waiting","handoff"):
                return
            observed=receipt.get("result") or {}
            expected=resolve(node.get("match",{}),{r["stage"]:r for r in history})
            passed=receipt["state"]=="succeeded" and all(isinstance(observed,dict) and observed.get(k)==v for k,v in expected.items())
            reason = receipt.get("detail")
            if stage == "RehearsalTamper":
                passed = receipt["state"] == "failed" and reason == rehearsal.DECLINE
            if passed and checks_enabled and stage in ("Deploy", "Verify"):
                prepared = next(r["observed"]["preparation"] for r in reversed(history) if r["stage"] == "Compile")
                checks = prepared["checks"]
                if stage == "Deploy":
                    passed = (observed.get("installed_checks") == checks and observed.get("target_hub")
                              and type(observed.get("generation")) is int and observed.get("release")
                              and observed.get("publication_receipt") == checks["build"]
                              and installed.flow_runtime_matches(observed))
                    if managed_migration:
                        binding = body["input"]["publication"]["migration"]
                        passed = passed and observed.get("migration_binding") == binding
                        if "rehearsal" in binding:
                            proof = latest["RehearseMigration"]["observed"]
                            passed = passed and observed.get("migration_package") == {
                                key:proof[key] for key in ("package","intent","rehearsal")}
                else:
                    deployed = next(r["observed"] for r in reversed(history) if r["stage"] == "Deploy")
                    passed = (installed.operation_match(observed, deployed, checks) and observed["passed"]
                              and all(observed.get(key) == deployed.get(key)
                                      for key in ("suite","schema_observation","schema_version","launcher",
                                                  "fresh_target","migration_binding","migration_package")))
                    if passed and spec.get("rehearsal_case"):
                        witness = observed.get("rehearsal") or {}
                        challenge = next(r for r in reversed(history) if r["stage"] == "RehearsalTamper")
                        passed = witness.get("challenge") == challenge["id"] and witness.get("decline") == rehearsal.DECLINE
                if not passed:
                    reason = ("Coder must resolve installed checks. Installed behavior differed from the reviewed recipe."
                              if stage == "Verify" and observed.get("passed") is False
                              else "Deployer must resolve installed checks. Evidence differs from the prepared build or serving target.")
            if passed and scratch_case and stage == "Verify" and not observed.get("scratch_probe"):
                passed = False
                reason = "installed disposable scratch probe receipt missing"
            detail=encode(observed) if passed else encode({"receipt":ident,"state":receipt["state"],"observed":observed,"expected":expected,"detail":reason})
            result={"id":ident,"stage":stage,"exports":[],"observed":observed,
                    "report":{"outcome":"passed" if passed else "failed","detail":detail}}
            if not passed and receipt.get("deployment_failure"):
                result["deployment_failure"] = receipt["deployment_failure"]
            if stage == "RehearsalTamper":
                result["decline"] = reason
                result["receiver_state"] = receipt["state"]
                if passed:
                    result["report"]["detail"] = reason
            parent=issue["parent"]
        else:
            receipt=self.core.call("PUT","/occurrences/"+ident,body)
            if stage == mediator:
                with self.db:
                    self.mediation_observation(ident, "entry-context", "observed",
                                               stage_before=stage, blocked_stage=waiting.get("stage"),
                                               blocked_reason=waiting.get("handoff_failure") or
                                                   waiting.get("report", {}).get("detail"))
            if receipt.get("case_handoff"):
                with self.db:
                    self.db.execute("UPDATE case_fact_inputs SET manifest=coalesce(manifest,?) WHERE issue=? AND position=?",
                                    (encode(receipt["case_handoff"]),issue["id"],issue["position"]))
            if spec.get("route_overrides"):
                with self.db:
                    routes.admitted(self.db, issue, ident, receipt)
            if self.sync_allowance_pause(issue, ident, receipt):
                return
            if receipt["state"] in ("queued","running"):
                recovery_detail = receipt.get("detail") if receipt["state"] == "queued" else None
                if recovery_detail or issue["state"]=="waiting":
                    with self.db:
                        self.db.execute("UPDATE issues SET state=?, detail=? WHERE id=?",
                            ("waiting" if recovery_detail else "running", recovery_detail or "", issue["id"]))
                return
            if not receipt["report"]:
                reason = receipt.get("detail") or receipt["state"]
                if spec.get("mediate_halts") and receipt.get("halt") and mediator:
                    worker_outcome = (receipt.get("worker_session") or {}).get("outcome") or {}
                    result = {"id":ident, "stage":stage, "exports":receipt["halt"]["evidence"],
                              "halt":{"kind":"provider","stage":stage,"receipt":ident,"reason":reason,
                                      "classification":worker_outcome.get("kind")},
                              "report":{"outcome":"failed","detail":reason}}
                    with self.db:
                        self.settle_step(issue, result, mediator if stage != mediator else None,
                                         "running" if stage != mediator else "blocked", reason, ident)
                else:
                    with self.db:
                        if stage == mediator:
                            self.mediation_observation(ident, "flow-terminal",
                                                       "cancelled" if receipt["state"] == "cancelled" else "unresolved",
                                                       stage_before=stage, state_after=receipt["state"], diagnostic=reason)
                        self.block(issue, reason)
                return
            result={**receipt,"stage":stage}
            parent=ident
        outcome=result["report"]["outcome"]
        if body.get("halted_occurrence"):
            detail = result["report"]["detail"]
            with self.db:
                self.settle_step(issue, result, stage, "waiting", detail, parent)
                self.queue_scope_notice(issue["id"], result)
            return
        if checks_enabled and stage == "Acceptor" and outcome == "mediate":
            try:
                registry = installed.late_registry_checks(result["report"]["detail"])
            except installed.HandoffError as error:
                self.block(issue, str(error))
                return
            if registry and not any(entry.get("disposable_utility_readiness") for entry in history):
                self.advance_disposable_registry(issue, history, result, parent, registry)
                return
        handoff_role = None
        if checks_enabled and outcome == "failed" and stage in ("Deploy", "Verify", "RehearsalTamper"):
            handoff_role = next((role for role in ("Tester", "Reviewer", "Coder", "Deployer")
                                 if (reason or "").startswith(role + " must resolve installed checks.")), None)
            if handoff_role:
                result["handoff_failure"] = reason
                if observed.get("probe_result"):
                    result["handoff_failure"] += " Probe result " + encode(observed["probe_result"])
                if mediator and handoff_role == "Tester" and installed.unavailable_capability(reason):
                    result["mediation_resume"] = handoff_role
                    handoff_role = mediator
        if managed_migration and stage == "InspectMigration" and outcome == "passed":
            if observed["issue"] != issue["id"] or observed["definition"] != issue["digest"]:
                raise ValueError("migration inspection returned a different case")
            if not observed["changes_schema"]:
                handoff_role = node["same_schema"]
        if managed_migration and stage == "RehearseMigration" and outcome == "failed":
            if any(prior["stage"] == stage and prior["report"]["outcome"] == "failed"
                   and prior.get("observed") == result["observed"]
                   and (json.loads(prior["report"]["detail"]).get("detail") == reason)
                   for prior in history):
                handoff_role = mediator
        if managed_migration and stage == "Deploy" and outcome == "failed" and reason and reason.startswith(
                "Migrator must resolve installed checks."):
            # Refresh the starting release before planning a corrected migration.
            handoff_role = "InspectMigration"
        tester_mediates = stage == "Tester" and (
            outcome == "mediate" or (outcome == "blocked" and mediate_blocked))
        if checks_enabled and (tester_mediates or (
                outcome == "passed" and stage in ("Tester", "Coder", "Repair", "Reviewer", "Acceptor"))):
            try:
                self.settle_installed_stage(stage, history, result, issue=issue["id"],
                                            tester_batch_plan=batch_plans and node.get("passed") == "Coder",
                                            review_approval=body.get("review_approval"))
            except installed.HandoffError as error:
                handoff_role = self.installed_handoff_recovery(stage, history, result, error, mediator)
                result["handoff_failure"] = str(error)
                outcome = "failed"
        if checks_enabled and stage == "Deployer" and outcome == "failed":
            failure = next((entry for entry in reversed(history) if entry["id"] == body.get("deployment_failure")), {})
            if binding := failure.get("deployment_failure", {}).get("reservation"):
                if not self.reset_failed_disposable(issue, failure, binding, result):
                    return
        if outcome == "passed":
            if stage == "Deployer" and body.get("deployment_failure"):
                references = body.get("individual_context", json.loads(body["instructions"]))["deployment_recovery"]
                required = {references["receipt"]}
                if "deployment" in references:
                    required.add(references["deployment"])
                inspected = {entry["result"]["id"]
                             for entry in result.get("exports", [])
                             if entry["tool"] == "receipt.inspect.v1" and entry.get("result")}
                if not required.issubset(inspected):
                    self.block(issue, "Deployer did not inspect the required deployment receipts")
                    return
            if scratch_case and stage == "Acceptor":
                verified = next(r for r in reversed(history) if r["stage"] == "Verify")
                reference = verified["observed"].get("scratch_probe")
                if not reference or not any(
                    e["tool"] == "artifact.read.v1" and (e["result"] or {}).get("reference") == reference
                    for e in result.get("exports", [])
                ):
                    self.block(issue, "Test Acceptor did not export a read of the installed scratch probe receipt")
                    return
            present={e["tool"] for e in result.get("exports",[])}
            required = set(node.get("requires", []))
            if checks_enabled and stage == "Tester":
                required.discard("case.check.v1")  # The original failure may be from an earlier Tester occurrence.
                tester = result.get("installed_tester") or {}
                if tester.get("batch_acceptance") or tester.get("recipe"):
                    required.discard("artifact.put.v1")  # A saved regression and recipe or plan can be reused.
            if checks_enabled and stage in ("Coder", "Repair") and result.get("installed_patch") in regression.retained_patches(history, result):
                required.discard("artifact.put.v1")  # Exact scoped read reuses the retained patch receipt.
            if missing := sorted(required - present):
                reason = "required evidence missing from " + stage + ": " + ", ".join(missing)
                if spec.get("mediate_halts") and mediator and stage != mediator:
                    result["handoff_failure"] = reason
                    outcome = "failed"
                    handoff_role = mediator
                else:
                    self.block(issue, reason)
                    return
        if stage == "Acceptor" and outcome == "passed" and checks_enabled:
            deployed = next(entry for entry in reversed(history) if entry["stage"] == "Deploy")
            if deployed["observed"].get("fresh_target"):
                release = "release-disposable-" + digest([issue["id"],result["report_id"]])[:32]
                receipt = self.delivery.call("PUT","/invocations/"+release,{"job":"flow-deployment",
                    "tool":"maintenance.release-disposable.v1",
                    "input":{"deployment":deployed["id"],"acceptance":result["report_id"]}})
                if receipt["state"] in ("queued","running","remote-queued","remote-running","waiting","handoff"):
                    return
                reset = receipt.get("result") or {}
                expected = {"issue":issue["id"], "slot":deployed["observed"]["fresh_target"],
                            "publication":deployed["observed"]["publication_receipt"],
                            "artifact_sha256":deployed["observed"]["artifact_sha256"], "deployment":deployed["id"],
                            "acceptance":result["report_id"], "released":True, "baseline":"empty"}
                for field in ("flow_runtime", "disposable_vm"):
                    if field in deployed["observed"]:
                        expected[field] = deployed["observed"][field]
                if receipt["state"] != "succeeded" or any(reset.get(key) != value for key, value in expected.items()):
                    self.block(issue, "Disposable reset requires reconciliation: " + release)
                    return
                result["disposable_reset"] = {"receipt":release, **reset}
        successor = handoff_role or (stage if outcome in ("clarification","blocked") else node.get(outcome))
        if (mediator and stage != mediator and outcome == "failed"
                and (spec.get("mediate_halts") or spec.get("repeat_blockers")) and successor is None):
            result["mediation_resume"] = stage
            successor = mediator
        if (spec.get("mediate_halts") and stage != mediator and outcome == "failed"
                and successor == mediator and not result.get("awaiting_owner")):
            result["halt"] = {"kind":"handoff","stage":stage,"receipt":result.get("report_id", ident),
                              "reason":result.get("handoff_failure", result["report"]["detail"])}
            result.setdefault("mediation_resume", stage)
        if stage == "Acceptor" and outcome == "passed" and spec.get("managed_followup"):
            successor = "$production-eligible"
        if stage == "Batcher" and outcome == "passed":
            detail = json.loads(result["report"]["detail"])
            if isinstance(detail,dict) and "units" in detail:
                group = self.core.call("PUT","/batch-followups/"+issue["id"],{"report":result["report_id"]})
                result["managed_split"] = group
                result["report"]["detail"] = f"Waiting for independently accepted units in {group['group']}."
                successor = None
            else:
                placement = self.place_member(issue, body, result["report"]["detail"])
                result["placement"] = placement
                result["report"]["detail"] = (
                    f"First flow complete - awaiting deployment. Batch {placement['batch']} revision {placement['revision']}."
                )
        if (stage == "Deployer" and outcome == "passed" and successor == "Verify"
                and (body.get("deployment_failure") or spec.get("automatic_disposable"))
                and spec["steps"]["Deploy"].get("operation") == "maintenance.deploy.v1"):
            deployment = next((r for r in reversed(history) if r["stage"] == "Deploy"), None)
            if deployment is None and spec.get("rehearsal_case"):
                successor = "RehearsalTamper"
            elif deployment and deployment["report"]["outcome"] == "failed":
                successor = "Deploy"
        if (outcome == "mediate" and stage != mediator) or (outcome == "blocked" and mediate_blocked):
            successor = mediator
        waiting_route = successor == "$waiting"
        if waiting_route:
            mediation_outcomes = ("mediate", "blocked") if spec.get("mediate_blocked") else ("mediate",)
            successor = next((
                r.get("mediation_resume", r["stage"]) for r in reversed(history)
                if r["stage"] != mediator
                and (r.get("mediation_resume") or r["report"]["outcome"] in mediation_outcomes)), None)
        registered_route = spec.get("route_overrides") and any(
            entry.get("tool") == routes.TOOL for entry in result.get("exports", []))
        if spec.get("mediation_routes") and stage == mediator and outcome == "passed":
            try:
                plan = None if registered_route else mediation_route(spec, history, result)
                if plan and spec.get("route_overrides") and routes.read(self.db, issue["id"])["active"]:
                    raise ValueError("proposal: use the registered routing action to revise the active queue")
                if not plan and revision and not registered_route:
                    raise ValueError("proposal: submit the revised routing request or ask for clarification")
                batch_plan = installed.batch_plan(result["report"]["detail"]) if spec.get("batch_acceptance_plans") else None
                if batch_plan is not None:
                    if not batch_gap or successor != "Tester" or plan or registered_route:
                        raise ValueError("A Mediator batch acceptance plan needs Tester's unresolved gap and saved baseline.")
                    result["batch_acceptance"] = {"mediator":installed.receipt(result),"plan":batch_plan}
            except ValueError as error:
                result["mediation_route_error"] = str(error)
                result["handoff_failure"] = str(error)
                successor = mediator
            else:
                if plan:
                    if any(field in plan for field in SCOPE_FIELDS):
                        gate = scope_change_gate(issue, spec, history, result, plan)
                        self.wait_for_scope_change(issue, result, gate)
                        return
                    result["mediation_route"] = plan
                    successor = plan["next_stage"]
        if waiting_route and not successor:
            result["handoff_failure"] = "The pinned route has no waiting stage to resume."
            outcome = "blocked"
        if outcome == "passed" and history:
            plan = history[-1].get("mediation_route")
            if plan and plan["next_stage"] == stage and plan["return_stage"]:
                successor = plan["return_stage"]
        ordered_plan = None
        if registered_route and outcome == "passed" and not result.get("handoff_failure"):
            try:
                instructions = json.loads(body["instructions"]) if "instructions" in body else {}
                contract = body.get("test_evidence", {}).get(
                    "routing_contract", body.get("individual_context",
                        body.get("handoff_overflow", instructions)).get("routing_contract"))
                ordered_plan = routes.proposal(self.db, issue, result, contract)
                if ordered_plan and "regression_replacement" in ordered_plan:
                    regression.validate(ordered_plan["regression_replacement"], regression.candidates(history), regression.selected(history))
            except ValueError as error:
                result["mediation_route_error"] = str(error)
                result["handoff_failure"] = str(error)
                successor = mediator
            if ordered_plan and any(field in ordered_plan for field in SCOPE_FIELDS):
                if stage != mediator:
                    result["handoff_failure"] = "scope: Mediator must seek the owner decision before revising approved scope"
                    successor, ordered_plan = mediator, None
                else:
                    available = routing_receipts(history)
                    refs = list(dict.fromkeys(ref for step in ordered_plan["steps"] for ref in step["evidence"]))
                    plan = {**ordered_plan, "next_stage":ordered_plan["steps"][0]["stage"],
                            "return_stage":ordered_plan["resume_stage"], "route_override":ordered_plan,
                            "evidence":[{"id":ref,"tool":available[ref]} for ref in refs]}
                    gate = scope_change_gate(issue, spec, history, result, plan)
                    # Core binds approval to the actual registered proposal rather than narrative.
                    gate["binding"]["proposal_sha256"] = digest(next(e["result"]["proposal"] for e in reversed(result["exports"]) if e["tool"]==routes.TOOL))
                    self.wait_for_scope_change(issue, result, gate)
                    return
        if successor == "$production-eligible" or (
                successor and spec["steps"][successor].get("operation") == "maintenance.promote.v1"):
            successor = None
            state = "eligible"
        else:
            state = "accepted" if successor is None and outcome=="passed" else "running" if successor else "blocked"
        detail = result.get("handoff_failure", result["report"]["detail"])
        with self.db:
            current = self.db.execute("SELECT position,state,parent,digest FROM issues WHERE id=?", (issue["id"],)).fetchone()
            if tuple(current) != (issue["position"],issue["state"],issue["parent"],issue["digest"]):
                return
            if spec.get("route_overrides"):
                if ordered_plan:
                    routes.apply(self.db, issue, ordered_plan)
                    successor = ordered_plan["steps"][0]["stage"]
                successor = routes.settled(self.db, issue, result, successor)
                if state not in ("eligible", "cancelled"):
                    state = "accepted" if successor is None and outcome=="passed" else "running" if successor else "blocked"
            settled = self.settle_step(issue, result, successor, state, detail, parent)
            if settled and stage == "Acceptor" and outcome == "passed":
                if successor:
                    next_action = f"Continue to {successor}."
                elif state == "eligible":
                    next_action = "Review the disposable acceptance receipt for production eligibility."
                else:
                    next_action = "Review the passing disposable acceptance receipt."
                self.queue_acceptance_notice(issue["id"], result, history, next_action)

    def reset_failed_disposable(self, issue, failure, binding, result):
        inspected = {entry["result"]["id"] for entry in result.get("exports", [])
                     if entry["tool"] == "receipt.inspect.v1" and entry.get("result")}
        if failure["id"] not in inspected:
            self.mediate_failed_disposable(issue, failure, binding, result,
                                           "Deployer must inspect the original failure before releasing its reservation.")
            return False
        request = "reset-disposable-" + digest([issue["id"], result["report_id"]])[:32]
        inputs = {"failure":failure["id"], "reconciliation":result["report_id"]}
        receipt = self.delivery.call("PUT","/invocations/"+request,{"job":"flow-deployment",
                                     "tool":"maintenance.release-failed-disposable.v1","input":inputs})
        if receipt["state"] in ("queued","running","remote-queued","remote-running","waiting","handoff"):
            return False
        observed = receipt.get("result") or {}
        expected = {**binding, **inputs, "issue":issue["id"], "released":True, "baseline":"empty"}
        if receipt["state"] != "succeeded" or any(observed.get(key) != value for key, value in expected.items()):
            self.mediate_failed_disposable(issue, failure, binding, result,
                "Failed disposable reset requires reconciliation: " + request + ": " +
                str(receipt.get("detail") or observed.get("error") or "reset evidence differs from its reservation"),
                request=request)
            return False
        result["disposable_reset"] = {"receipt":request, **observed}
        return True

    def mediate_failed_disposable(self, issue, failure, binding, result, reason, *, request=None):
        mediator = json.loads(issue["definition"]).get("mediate")
        if not mediator:
            self.block(issue, reason)
            return
        recovery = {"failure":failure["id"], "reservation":binding,
                    "reconciliation":result["report_id"], "reason":reason}
        if request:
            recovery["reset"] = request
        handoff = {"id":"occ-" + digest([issue["id"], issue["position"]])[:36],
                   "stage":"Deployer", "exports":result.get("exports", []),
                   "report":{"outcome":"mediate", "detail":encode({"disposable_recovery":recovery})},
                   "disposable_recovery":recovery, "mediation_resume":"Deployer",
                   "deployment_failure":failure["deployment_failure"]}
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO steps VALUES(?,?,?,?,NULL)",
                            (issue["id"], issue["position"], issue["stage"], "{}"))
            self.settle_step(issue, handoff, mediator, "running", reason, issue["parent"])

    def advance_disposable_registry(self, issue, history, result, parent, registry):
        deployed = next(entry for entry in reversed(history) if entry["stage"] == "Deploy")
        reservation = deployed["observed"].get("fresh_target")
        if not reservation:
            self.block(issue, "Late utility readiness requires the original fresh disposable reservation.")
            return
        readiness = "prepare-registry-" + digest([issue["id"], result["report_id"]])[:32]
        inputs = {"deployment":deployed["id"], "acceptance":result["report_id"]}
        receipt = self.delivery.call("PUT","/invocations/"+readiness,{"job":"flow-deployment",
                                     "tool":"maintenance.prepare-disposable-utility.v1", "input":inputs})
        if receipt["state"] in ("queued","running","remote-queued","remote-running","waiting","handoff"):
            return
        observed = receipt.get("result") or {}
        expected = {**inputs, "issue":issue["id"], "slot":reservation,
                    "publication":deployed["observed"]["publication_receipt"],
                    "artifact_sha256":deployed["observed"]["artifact_sha256"],
                    "hub":deployed["observed"]["target_hub"], "generation":deployed["observed"]["generation"],
                    "operations_sha256":digest(registry)}
        if receipt["state"] != "succeeded" or any(observed.get(k) != value for k, value in expected.items()):
            self.block(issue, "Disposable registry readiness requires reconciliation: " + readiness)
            return
        result["disposable_utility_readiness"] = {"receipt":readiness, **observed}
        with self.db:
            self.settle_step(issue, result, "Acceptor", "running", "Disposable registry enrollment verified.", parent)

    def settle_step(self, issue, result, successor, state, detail, parent):
        fact_input = self.db.execute("SELECT pins,manifest FROM case_fact_inputs WHERE issue=? AND position=?",
                                     (issue["id"], issue["position"])).fetchone()
        if fact_input and json.loads(fact_input["pins"]):
            result = {**result, "case_fact_inputs":json.loads(fact_input["pins"]),
                      "case_manifest_input":json.loads(fact_input["manifest"]) if fact_input["manifest"] else None}
        updated = self.db.execute(
            "UPDATE issues SET stage=?,position=position+1,state=?,detail=?,parent=? "
            "WHERE id=? AND position=? AND state=? AND parent IS ? AND digest=?",
            (successor or issue["stage"], state, detail, parent, issue["id"], issue["position"],
             issue["state"], issue["parent"], issue["digest"]))
        if updated.rowcount:
            self.db.execute("UPDATE steps SET result=? WHERE issue=? AND position=?",
                            (encode(result), issue["id"], issue["position"]))
            if issue["stage"] == json.loads(issue["definition"]).get("mediate"):
                choice = result.get("scope_change_decision", {}).get("choice")
                if state == "cancelled":
                    status = "cancelled"
                elif choice == "request_revision" or result.get("handoff_failure") or result.get("mediation_route_error"):
                    status = "rejected"
                elif state == "waiting" or (result.get("awaiting_owner") and not choice):
                    status = "owner-pending"
                elif result.get("report", {}).get("outcome") == "passed":
                    status = "applied"
                else:
                    status = "unresolved"
                self.mediation_observation(result.get("id"),
                    "flow-owner-settled" if choice else "flow-settled", status,
                    stage_before=issue["stage"], stage_after=successor, state_after=state,
                    diagnostic=result.get("mediation_route_error") or result.get("handoff_failure")
                        or ("Owner scope decision: " + choice if choice else None))
        return bool(updated.rowcount)

    @staticmethod
    def installed_handoff_recovery(stage, history, result, error, mediator):
        rejection = result.get("installed_handoff_rejection")
        if stage in ("Coder", "Repair") and rejection:
            previous = next((entry for entry in reversed(history) if entry["stage"] == stage), None)
            prior = (previous or {}).get("installed_handoff_rejection", {})
            if (mediator and prior.get("kind") == rejection["kind"]
                    and prior.get("expected_regression") == rejection["expected_regression"]):
                result["mediation_resume"] = stage
                return mediator
        return error.role

    @staticmethod
    def installed_context(stage, history, latest, context, evidence):
        batch = next((r["batch_acceptance"] for r in reversed(history) if r.get("batch_acceptance")), None)
        if batch:
            if stage != "Reviewer":
                context["batch_acceptance"] = batch
            report = installed.batch_plan_author(batch)["report"]
            evidence[report] = {"id":report,"tool":"case.report.v1"}
        if stage == "Tester" and batch:
            context["instruction"] += (
                " The authorized installed check is required at Batch Test Acceptor on disposable. "
                "Use the saved failing regression. If you author the installed Python program here, export it "
                'and name its artifact receipt in report detail as JSON with a "program" key. '
                "The program reads one JSON binding line on stdin, "
                "can send JSON-line requests to the disposable broker and must emit the assertion result list. "
                "Read flow/acceptance_program.py for the protocol. Declare program_requirements in the same JSON "
                "report detail: a bounded list of request (identity, method, exact path or enrolled route), action/fixture (action), "
                "utility (tool), or restart operations. Declarations require no future live evidence. "
                "For a flow-stage fixture, name the stage it must reach. For owner-notice, name the kind (scope or acceptance). "
                "When exporting a separate installed program, "
                'name its artifact ID in JSON report detail as {"program":"artifact invocation ID"}. '
                "If the individual reservation needs its own registry, include disposable_registry with "
                "exact utility tool-check registrations, each giving id and definition with input and expected. "
                "Retain saved source regression references after mediation without exporting copies. "
                "Report passed to Coder when the regression proves the baseline gap. Batch Test Acceptor can "
                "finish any deferred test steps when the combined candidate is running. "
                "If an approved assertion needs a reusable test tool for setup, observation or computation, record utility_requests "
                "in JSON report detail as a list with one entry per missing utility. Give each entry "
                "its utility, issue, approved assertion ID and purpose. Describe the test operations and expected result. "
                "Flow retains the request for batch planning and independently enrolls the utility before "
                "the combined test. Use utilities/README.md for a disposable program that declares its API "
                "routes and temporary identities; its code runs against the assigned isolated disposable.")
        elif stage == "Tester":
            context["instruction"] += (
                " When the installed check recipe is needed, export it as one additional artifact."
                " Reuse a saved recipe if it still meets the acceptance criteria."
                ' The recipe has keys schema and steps. Use schema "ascin.installed-check-recipe.v1".'
                " Include one to seven steps, each with id, operation, field and equals."
                " Use a lowercase step ID with letters, digits or hyphens."
                " Operations include hub.field.v1 with draining, generation, release or schema_version,"
                " and fixture.job-open.v1 with receiver, job_type or commit. At most one fixture job is allowed."
                " Where enrolled, fixture.manifest-history.v1 checks history_matches_publications and empty_history"
                " on reusable disposable fixtures. Both fields are booleans."
                " Where enrolled, fixture.managed-hints.v1 checks ordered_readback, identical_retry and unhinted_open."
                ' An equality can use a bounded JSON scalar or {"bound":"commit"} with commit, generation,'
                " release or artifact_sha256 bound to the serving build. Select checks that prove the scoped behavior."
                " If the proposed operation or field is unavailable or its enrollment cannot be confirmed,"
                " report mediate before review with the criterion, proposed check, missing capability and requested proof."
                " Export the regression and failing baseline with that report if they are available."
                " For own-Core utility registration, add disposable_registry with exact tool-check registrations, "
                "each giving a versioned utility id and definition with input and expected. "
                " Keep the recipe within 8192 UTF-8 bytes. When replacing a recipe, retain the original regression and baseline"
                " and export only the replacement recipe."
                " For an originating-thread callback, assert delivery to the enrolled inbox, an authenticated answer"
                " that resumes the same case, and any Test Acceptor notice required by the brief."
                " Use the reusable fixture actions. Keep credentials and destination IDs out of the recipe.")
        original = regression.selected(history)
        if original:
            if stage != "Reviewer":
                context["installed_baseline"] = original
            else:
                context["selected_baseline"] = original
            evidence[original["regression"]["invocation"]] = {"id":original["regression"]["invocation"],"tool":"artifact.put.v1"}
            evidence[original["baseline"]] = {"id":original["baseline"],"tool":"case.check.v1"}
            for approval in original.get("approval_chain", []):
                evidence[approval["report"]] = {"id":approval["report"],"tool":"case.report.v1"}
            report = original["tester"]["report"]
            evidence[report] = {"id":report,"tool":"case.report.v1"}
        if stage == "Tester":
            context["tester_evidence"] = {
                "retained": {"context":"installed_baseline"} if original else {},
                "current_report": {"scope":"current-job", "state":"succeeded",
                                   "retained_references_are_exports":False},
            }
            context["instruction"] += (
                " Reuse the active approved baseline and regression in installed_baseline when present. "
                "Flow carries them forward automatically. In case.report.v1 evidence, list only "
                "succeeded current-job receipts, including new artifacts or authorized reads of retained evidence.")
        if original and stage in ("Coder", "Repair"):
            retained = next((r.get("installed_patch") or next(iter(r.get("installed_handoff_rejection", {}).get("retained_patches", [])), None)
                             for r in reversed(history) if r.get("installed_patch") or r.get("installed_handoff_rejection", {}).get("retained_patches")), None)
            if retained:
                context["retained_candidate_patch"] = retained
                evidence[retained["invocation"]] = {"id":retained["invocation"],"tool":"artifact.put.v1"}
            context["instruction"] += (
                " Run case.check.v1 with regression set to the exact full "
                + ("active_regression reference from evidence_lookup" if stage == "Coder"
                   else "installed_baseline.regression reference")
                + " and patch set to your exported patch; export the passing check and that patch. "
                "A byte-identical re-export or supplemental regression does not replace the active approved receipt. "
                "Reuse the retained patch when correcting a rejected handoff; export a current artifact.read.v1 for its exact reference.")
        routing = context.get("mediation_route", {})
        correction = stage == "Tester" and routing.get("return_stage") == "Reviewer"
        if stage == "Reviewer" or correction:
            author = next((r for r in reversed(history) if r.get("installed_patch")), None)
            if not author:
                raise installed.HandoffError("Coder", "Supply the independently testable candidate patch.")
            patch = author["installed_patch"]
            evidence[patch["invocation"]] = {"id":patch["invocation"],"tool":"artifact.put.v1"}
        if correction:
            context["candidate_patch"] = patch
            context["instruction"] += (
                " If this correction adds a supplemental regression, export it and its settled check on candidate_patch. "
                "Independent Reviewer will rerun that regression on this patch.")
        if stage == "Reviewer":
            tester = next((r for r in reversed(history) if r.get("installed_tester")), None)
            if not tester or not original:
                raise installed.HandoffError("Tester", "Supply the validated test plan and active approved regression.")
            plan = tester["installed_tester"]
            recipe, batch = plan["recipe"], plan.get("batch_acceptance")
            fields = installed.approval_fields(original, recipe, patch, batch)
            context["installed_check_contract"] = installed.SCHEMA
            coverage = supplemental_coverage(history)
            receipts = {key: evidence[key]["tool"] for key in (
                patch["invocation"], original["regression"]["invocation"], original["baseline"],
                original["tester"]["report"], *(approval["report"] for approval in original.get("approval_chain", [])))}
            reports = [author["report_id"], tester["report_id"]]
            if batch:
                reports.append(installed.batch_plan_author(batch)["report"])
            receipts.update(dict.fromkeys(reports, "case.report.v1"))
            for ref in (recipe, (batch or {}).get("program"), *coverage):
                if ref:
                    receipts[ref["invocation"]] = "artifact.put.v1"
            for ident, tool in receipts.items():
                evidence.setdefault(ident, {"id":ident, "tool":tool})
            return {"schema":installed.REVIEW_APPROVAL, "fields":fields, "receipts":receipts,
                    "recipe":recipe, "batch_acceptance":batch, "supplemental_coverage":coverage}
        if stage == "Acceptor":
            verify = latest["Verify"]
            deploy = latest["Deploy"]
            observed = verify["observed"]
            deployed = deploy["observed"]
            identity_fields = ("commit", "generation", "release", "artifact_sha256",
                               "publication_receipt", "target_hub")
            context["installed_verification"] = {
                "verification": verify["id"], "deployment": deploy["id"],
                "result": {key: observed[key] for key in (*identity_fields, "installed_checks", "probe_result")},
                "deployed": {key: deployed[key] for key in identity_fields},
            }
            if observed.get("fresh_target"):
                context["installed_verification"]["deployed"]["fresh_target"] = deployed["fresh_target"]
                context["installed_verification"]["result"]["fresh_target"] = observed["fresh_target"]
                for field in ("flow_runtime", "disposable_vm"):
                    if field in deployed:
                        context["installed_verification"]["deployed"][field] = deployed[field]
                        context["installed_verification"]["result"][field] = observed[field]
                readiness = next((entry["disposable_utility_readiness"] for entry in reversed(history)
                                  if entry.get("disposable_utility_readiness")), None)
                if readiness:
                    context["disposable_utility_readiness"] = readiness
                    context["instruction"] += " Resume on the same reservation using the retained utility readiness receipt."
                elif observed.get("utility_enrollment"):
                    context["disposable_utility_readiness"] = observed["utility_enrollment"]
                else:
                    context["instruction"] += (
                        " If this reservation needs its own utility validator, export the probe proof read "
                        "and report mediate with disposable_registry in JSON detail. List each exact versioned "
                        "utility id and definition with input and expected. Flow will prepare the same reservation.")
            if observed.get("schema_observation"):
                context["installed_schema"] = {"observed":observed["schema_observation"],
                    "serving":observed["schema_version"],"launcher":observed.get("launcher")}
            if proof := observed.get("migration_package"):
                context["disposable_migration_rehearsal"] = {
                    "receipt":proof["rehearsal"],"schema_version":proof["package"]["schema_version"],
                    "commit":proof["package"]["commit"],"intent":proof["intent"],
                }
            if observed.get("suite"):
                context["reviewed_release_suite"] = observed["suite"]
                context["instruction"] += (
                    " Independently inspect the release suite check with receipt.inspect.v1 and export the read."
                    " It must be settled on the exact commit and release in reviewed_release_suite."
                )
            if "Compile" in latest:
                context["reviewed_build_receipt"] = latest["Compile"]["id"]
            context["instruction"] += (
                " Read the retained reviewed build receipt when supplied. Read probe_result via artifact.read.v1 and "
                "export the read. Compare the case, review, build, delivery and verification references and serving identity.")
            if observed["installed_checks"].get("batch_acceptance"):
                context["instruction"] += (
                    " The supplied plan requires live behavior evidence at Batch Test Acceptor. Judge the active approved "
                    "regression and serving-build verification for individual acceptance. Keep the batch obligation open.")
            else:
                context["instruction"] += " Read the Tester recipe too, export its read and verify all observations."

    @staticmethod
    def settle_installed_stage(stage, history, result, *, issue=None, tester_batch_plan=False,
                               review_approval=None):
        if stage == "Tester":
            passed = result["report"]["outcome"] == "passed"
            original = regression.selected(history)
            if original is None:
                original = installed.baseline(result, required=passed)
                if original is not None:
                    result["installed_baseline"] = original
            if passed:
                route = history[-1].get("mediation_route", {}) if history else {}
                if route.get("next_stage") == "Tester" and route.get("work_kind") == "coverage_only":
                    patch = next(r["installed_patch"] for r in reversed(history) if r.get("installed_patch"))
                    artifacts = [entry["result"] for entry in installed.exported(result, "artifact.put.v1", lambda e:
                        installed.reference(e["result"]) and e["id"] == e["result"]["invocation"]
                        and e["result"]["sha256"] != original["regression"]["sha256"])]
                    checked = [entry["result"] for entry in installed.exported(
                        result, "case.check.v1", lambda e: isinstance(e.get("result"), dict))]
                    coverage = [ref for ref in artifacts if any(
                        check.get("passed") is True and check.get("base") == original["base"]
                        and check.get("patch") == patch and check.get("regression") == ref for check in checked)]
                    if not coverage:
                        raise installed.HandoffError("Tester", "Export supplemental coverage passing on the retained candidate.")
                    result["supplemental_coverage"] = coverage
                previous = next((r["installed_tester"] for r in reversed(history) if r.get("installed_tester")), {})
                batch = next((r["batch_acceptance"] for r in reversed(history) if r.get("batch_acceptance")), None)
                if tester_batch_plan:
                    plan = installed.batch_plan(result["report"]["detail"], role="Tester")
                    if plan is not None:
                        if batch:
                            raise installed.HandoffError("Tester", "Retain the existing batch acceptance plan.")
                        if any(entry["tool"] == routes.TOOL for entry in result.get("exports", [])):
                            raise installed.HandoffError("Tester", "Submit exceptional route proposals separately.")
                        batch = {"tester":installed.receipt(result),"plan":plan}
                        result["batch_acceptance"] = batch
                if batch:
                    regressions = installed.regression_digests(original, [*history, result])
                    prior_batch = previous.get("batch_acceptance")
                    if not prior_batch or installed.batch_plan_author(prior_batch) != installed.batch_plan_author(batch):
                        prior_batch = {}
                    saved = prior_batch.get("program")
                    program = installed.program_reference(result, regressions, saved)
                    if program:
                        batch = {**batch, "program":program}
                    requirements = installed.tester_program_requirements(result, prior_batch.get("program_requirements"))
                    if requirements is not None:
                        batch = {**batch, "program_requirements":requirements}
                    if prior_batch.get("utility_requests"):
                        batch = {**batch, "utility_requests":prior_batch["utility_requests"]}
                    try:
                        detail = json.loads(result["report"]["detail"])
                    except (ValueError, TypeError):
                        detail = {}
                    if prior_batch.get("disposable_registry"):
                        batch = {**batch, "disposable_registry":prior_batch["disposable_registry"]}
                    if isinstance(detail, dict) and "disposable_registry" in detail:
                        batch = {**batch, "disposable_registry":installed.registry_checks(detail["disposable_registry"])}
                    if isinstance(detail, dict) and "utility_requests" in detail:
                        batch = {**batch, "utility_requests":installed.utility_requests(
                            detail["utility_requests"], issue or result.get("issue"), batch["plan"]["assertions"])}
                result["installed_tester"] = {
                    "original": original,
                    "recipe": None if batch else installed.recipe_reference(result, original, saved=previous.get("recipe")),
                    **({"batch_acceptance":batch} if batch else {}),
                }
        if stage in ("Coder", "Repair"):
            original = regression.selected(history)
            patches = [e["result"] for e in installed.exported(result, "artifact.put.v1",
                       lambda e: installed.reference(e["result"]))]
            patches += regression.retained_patches(history, result)
            patches = list({p["invocation"]: p for p in patches}.values())
            checks = [{"check":entry["id"], **{field:(entry.get("result") or {}).get(field)
                                               for field in ("passed","regression","patch","base")}}
                      for entry in installed.exported(result, "case.check.v1", lambda _: True)]
            passed = [check for check in checks if check["passed"] is True and check["patch"] in patches]
            candidates = [patch for patch in patches if any(
                check["patch"] == patch and check["regression"] == original["regression"]
                and check["base"] == original["base"] for check in passed)]
            if len(candidates) != 1:
                if passed and not candidates:
                    kind = "wrong-regression-reference"
                    correction = "A byte-identical copy does not preserve the original receipt."
                elif len(candidates) > 1:
                    kind = "multiple-reviewed-patches"
                    correction = "Select one patch and its passing check for independent review."
                else:
                    kind = "missing-passing-check"
                    correction = "The handoff needs a passing check bound to the exported patch."
                result["installed_handoff_rejection"] = {
                    "kind":kind,"expected_regression":original["regression"],
                    "checks":checks,"retained_patches":patches}
                patch = patches[0] if len(patches) == 1 else "the selected patch"
                raise installed.HandoffError(stage,
                    "Run case.check.v1 with regression=" + encode(original["regression"]) +
                    " and patch=" + encode(patch) + " then export that passing check and patch. " +
                    correction + " Recent check receipts=" + encode([check["check"] for check in checks[-3:]]) + ".")
            result["installed_patch"] = candidates[0]
        if stage == "Reviewer":
            tester = next(r for r in reversed(history) if r.get("installed_tester"))
            spec = {**tester["installed_tester"], "original": regression.selected(history)}
            recipe = spec["recipe"]
            if recipe:
                tester = next(r for r in reversed(history) if any(
                    e["tool"] == "artifact.put.v1" and e.get("result") == recipe for e in r.get("exports", [])))
            patch = next(r["installed_patch"] for r in reversed(history) if r.get("installed_patch"))
            checks, candidate = installed.reviewed(
                result, spec["original"], tester, recipe, patch, spec.get("batch_acceptance"),
                assigned_fields=review_approval["fields"] if review_approval else None)
            checked = [entry["regression"] for entry in checks["source_regressions"]]
            if any(ref not in checked for ref in supplemental_coverage(history)):
                raise installed.HandoffError("Reviewer", "Independently rerun and export the exact supplemental coverage checks.")
            result["installed_review"] = {"checks": checks, "candidate": candidate}
        if stage == "Acceptor":
            verify = next(r for r in reversed(history) if r["stage"] == "Verify")
            deploy = next(r for r in reversed(history) if r["stage"] == "Deploy")
            observed = verify["observed"]
            ref = observed["probe_result"]
            checks = observed["installed_checks"]
            reads = {entry["result"]["reference"]["invocation"]: entry["result"] for entry in
                     installed.exported(result, "artifact.read.v1",
                         lambda e: installed.reference((e["result"] or {}).get("reference")))}
            suite = observed.get("suite")
            if suite and not installed.exported(result, "receipt.inspect.v1", lambda entry:
                    (entry["result"] or {}).get("id") == suite["check"]
                    and entry["result"].get("state") == "succeeded"
                    and entry["result"].get("tool") == "coordination.check.v1"):
                raise installed.HandoffError("Acceptor", "Inspect and export the passing suite receipt for the reviewed release.")
            required_refs = (ref,) if checks.get("batch_acceptance") else (ref, checks["recipe"])
            if any(reads.get(r["invocation"], {}).get("reference") != r for r in required_refs):
                raise installed.HandoffError("Acceptor", "Export reads of the exact installed probe proof and Tester recipe.")
            raw = [installed.artifact_bytes(r, reads[r["invocation"]].get("content"), "Acceptor")
                   for r in required_refs]
            try:
                proof = json.loads(raw[0])
                recipe = (installed.individual_recipe(checks, None, {}) if checks.get("batch_acceptance")
                          else json.loads(raw[1]))
            except (ValueError, RecursionError) as error:
                raise installed.HandoffError("Deployer", "The retained probe proof or recipe is unreadable.") from error
            if (not installed.proof_matches(proof, observed, deploy["observed"], checks, verify["id"], deploy["id"])
                    or not installed.observations_match(recipe, observed)):
                raise installed.HandoffError("Deployer", "The retained proof differs from the approved recipe or serving build.")

    def place_member(self, issue, assignment, detail):
        plan = json.loads(detail)
        if (not isinstance(plan,dict) or set(plan)!={"batch","reason"}
                or not isinstance(plan["reason"],str) or not plan["reason"].strip()):
            raise ValueError("Batcher must return a batch choice and rationale")
        path="/batch-placements/"+issue["id"]
        if plan["batch"] is None:
            return self.core.call("PUT",path,{"new_batch":True})
        context = assignment.get("handoff_overflow") or json.loads(assignment["instructions"])
        choice=next((b for b in context.get("open_batches", []) if b["batch"]==plan["batch"]),None)
        if choice is None:
            raise ValueError("Batcher chose a batch outside the assignment")
        try:
            return self.core.call("PUT",path,{"batch":choice["batch"],"expected_revision":choice["revision"]})
        except HTTPError as error:
            if error.code!=409:
                raise
            # The chosen draft may have frozen between assignment and report.
            return self.core.call("PUT",path,{"new_batch":True})

    def compile_candidate(self, issue, node, ident, history):
        if self.compiler is None:
            self.block(issue, "preflight compiler credential is unavailable")
            return
        spec = json.loads(issue["definition"])
        latest = {r["stage"]:r for r in history}
        reviewed = latest["Reviewer"]["installed_review"] if spec.get("installed_checks") is True else None
        review = reviewed["checks"]["check"] if reviewed else resolve(node["check"], latest)
        build_tool = node.get("build_tool", "coordination.compile.v1")
        body = {"job": "compile-" + ident, "tool": build_tool}
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO steps VALUES(?,?,?,?,NULL)",
                            (issue["id"], issue["position"], issue["stage"], encode(body | {"check":review})))
        # Opening and invoking are idempotent on the saved issue position.
        self.core.call("PUT", "/handoffs/" + review + "/flow-compile", {})
        job = self.compiler.call("PUT", "/jobs/" + body["job"], {
            "candidate":review, "job_type":"ascin.preflight.v1", "receiver":"ascin.coordination"})
        receipt = self.compiler.call("PUT", "/invocations/" + ident, body)
        if receipt["state"] in ("queued","running"):
            return
        result = receipt.get("result") or {}
        if receipt["state"] != "succeeded" or result.get("commit") != job["source_commits"]["coordination-source"]:
            self.block(issue, "preflight worker unavailable (" + ident + "): " + (receipt.get("detail") or receipt["state"]))
            return
        passed = result["passed"]
        artifact = receipt.get("artifact_sha256")
        if passed and node.get("build_tool") and not artifact:
            self.block(issue, "passing build did not retain a deployable artifact")
            return
        outcome = "passed" if passed else "failed"
        detail = result["diagnostic"] or "Exact reviewed candidate compiled."
        evidence = {"id":ident, "stage":issue["stage"], "exports":[], "observed":result | {"check":review, "artifact_sha256":artifact},
                    "report":{"outcome":outcome, "detail":detail}}
        if passed and reviewed:
            candidate = reviewed["candidate"]
            if result["commit"] != candidate["commit"]:
                self.block(issue, "Compile must resolve installed checks. The build differs from the reviewed commit.")
                return
            delivery_job = spec["steps"]["Deploy"]["job"]
            target = self.delivery.call("GET", "/jobs/" + delivery_job)
            evidence["observed"]["preparation"] = {
                "candidate": {**candidate, "check": review, "build": ident, "artifact_sha256": artifact},
                "checks": {**reviewed["checks"], "issue": issue["id"], "definition": issue["digest"],
                           "target": {"kind": "disposable", "job": delivery_job, "receiver": target["receiver"]},
                           "build": ident, "artifact_sha256": artifact},
            }
        with self.db:
            self.db.execute("UPDATE steps SET result=? WHERE issue=? AND position=?",
                            (encode(evidence), issue["id"], issue["position"]))
            successor = node[outcome]
            if passed and reviewed and spec.get("migration_packages") and not spec.get("rehearsal_case"):
                successor = "InspectMigration"
            self.db.execute("UPDATE issues SET stage=?,position=position+1,state='running',detail=? WHERE id=? AND position=?",
                            (successor, detail, issue["id"], issue["position"]))

    def block(self,issue,reason):
        with self.db:
            self.db.execute("UPDATE issues SET state='blocked', detail=? WHERE id=?",(reason,issue["id"]))


INDIVIDUAL_TASKS = {
    "Scoper": "Scope the requested change.",
    "Tester": "Establish or extend independent regression and acceptance evidence.",
    "Coder": "Implement the scoped change and run the independent regression.",
    "Reviewer": "Independently review the candidate and verify the exact evidence.",
    "Repair": "Resolve the mechanical build failure.",
    "Migrator": "Review the proposed data migration and preservation intent.",
    "Deployer": "Review the failed deployment and its prerequisites.",
    "Acceptor": "Verify the installed candidate against the approved criteria.",
    "Mediator": "Resolve the waiting role's question within existing authority.",
}


def minimal_individual_handoff(ident, stage):
    return {
        "job": "work-" + ident,
        "task": stage + ": " + INDIVIDUAL_TASKS[stage] + (
            " Read context with case.record.read.v1 using its section and revision."
            " For assignment views omit purpose, offset and limit; follow any page references."
            " Read the task view first, then only relevant scope, plan, decisions and evidence."
            " Follow the pinned role and exact report contract."),
        "context": {"section": "reviewed/assignment-" + ident + "/catalog", "revision": 1},
    }


def selective_test_handoff(context, latest, evidence, review_approval):
    baseline = context.pop("installed_baseline", None) or context.pop("selected_baseline", None)
    patch = context.pop("retained_candidate_patch", None)
    selection = {}
    if baseline:
        selection["baseline"] = baseline["baseline"]
        selection["approval_chain"] = [approval["report"] for approval in baseline.get("approval_chain", [])]
    else:
        for item in latest.get("Tester", {}).get("exports", []):
            result = item.get("result") or {}
            if item["tool"] == "case.check.v1" and result.get("passed") is False and result.get("patch") is None:
                selection["baseline"] = item["id"]
                break
    if review_approval:
        patch = review_approval["fields"]["patch"]["equals"]
    elif context["stage"] == "Reviewer":
        author = next((step for step in reversed(latest.values())
                       if step["stage"] in ("Coder", "Repair")), {})
        for item in reversed(author.get("exports", [])):
            result = item.get("result") or {}
            if item["tool"] == "case.check.v1" and type(result.get("passed")) is bool and result.get("patch"):
                patch = result["patch"]
                break
    if patch and patch["invocation"] in evidence:
        selection["patch"] = patch["invocation"]
    if review_approval and review_approval["recipe"]:
        selection["recipe"] = review_approval["recipe"]["invocation"]
    if contract := context.get("routing_contract"):
        selection["routing_contract"] = contract
        context["routing_contract"] = {key:contract[key] for key in ("schema", "tool", "revision")}
        context["instruction"] += " For delegated routing, inspect your own occurrence for the exact routing contract."
    for field in ("batch_acceptance", "handoff_failure"):
        context.pop(field, None)
    context["history"] = {role: entry for role, entry in context["history"].items()
                          if role in ("Scoper", "Mediator")}
    if "continuation_delta" in context:
        context["continuation_delta"].pop("report", None)
    context["evidence_lookup"] = {"section":"reviewed/test-evidence", "limit":8}
    context["instruction"] += (
        " Use case.record.read.v1 with evidence_lookup and a purpose. Start with active_regression,"
        " baseline_result and candidate_patch for the admitted selection. For a route without a selection,"
        " use source_regression and source_patch. Use candidate_result or source_check for results,"
        " regression_approval for the approved replacement chain, test_plan for plans,"
        " and findings for settled reports. Set offset to next until it is null. For a criterion ID,"
        " append /<criterion> to the section. Inspect exact receipts or read exact artifacts from the page."
    )
    return selection


def compact_handoff(context, history, evidence, *, occurrence=None, selective_evidence=False):
    def fits():
        return len(encode(context).encode("utf-8")) <= (4096 if occurrence else 16000)

    if fits() and (not occurrence or len(evidence) <= 64 or selective_evidence):
        return
    overflow = json.loads(encode(context)) if occurrence else None
    context["instruction"] += (
        " Read the referenced reports with receipt.inspect.v1 for complete findings before acting."
        " Inspect earlier owner decision references to read their full case_continuation answers."
    )
    if occurrence:
        context["handoff_overflow"] = occurrence
        context["instruction"] += (
            " Inspect the handoff_overflow occurrence with receipt.inspect.v1 for the stored handoff."
        )
    if not selective_evidence:
        context["evidence"] = [{"id":entry["id"],"tool":entry["tool"]} for entry in evidence.values()]
    if "case_owner_decisions" in context:
        decisions = context["case_owner_decisions"]
        latest = decisions[-1]
        context["case_owner_decisions"] = [{"parent":item["parent"]} for item in decisions]
        for item in decisions:
            evidence[item["parent"]] = {"id":item["parent"],"tool":"case.continuation"}
        if context.get("owner_decision") != latest["decision"]:
            context["owner_decision"] = latest["decision"]
    for entry in context.get("case_addenda", [])[:-1]:
        entry.pop("decision", None)
        evidence[entry["receipt"]] = {"id":entry["receipt"],"tool":"case.report.v1"}
    for entry in history:
        if fits():
            return overflow
        prior = context["history"].get(entry["stage"], {})
        receipt = entry.get("report_id")
        if receipt and prior.get("receipt") == receipt and "detail" in prior:
            evidence[receipt] = {"id":receipt,"tool":"case.report.v1"}
            prior.pop("detail")
        elif prior.get("detail") and "observed" in entry:
            prior["receipt"] = entry["id"]
            prior.pop("detail")
    if not fits() and context.get("case_addenda"):
        latest = context["case_addenda"][-1]
        latest.pop("decision",None)
        evidence[latest["receipt"]] = {"id":latest["receipt"],"tool":"case.report.v1"}
    if not fits() and overflow:
        if contract := context.get("routing_contract"):
            context["routing_contract"] = {key: contract[key] for key in ("schema", "tool", "revision")}
        if halt := context.get("unexpected_halt"):
            halt.pop("reason", None)
        for key in ("evidence", "history", "case_owner_decisions", "case_addenda", "handoff_failure",
                    "compile_diagnostic", "installed_verification", "reviewed_release_suite", "open_batches",
                    "accepted_member", "scope_change_revision", "applied_scope"):
            if fits():
                break
            context.pop(key, None)
    if not fits() and overflow:
        for key in ("request", "history", "case_addenda", "case_owner_decisions", "evidence"):
            context.pop(key, None)
            if fits():
                break
    # Exact approval/routing contracts and immediate constraints may justify a larger envelope.
    if len(encode(context).encode("utf-8")) > 16000:
        raise ValueError("required handoff fields exceed the assignment context limit")
    return overflow


def resolve(value, history):
    if isinstance(value, dict):
        if set(value) in ({"export","field"},{"step","field"}):
            if "export" in value:
                stage,tool=value["export"]
                receipt=next((r for r in reversed(history[stage]["exports"]) if r["tool"]==tool),None)
                if receipt is None:
                    raise ValueError(f"missing {tool} evidence from {stage}")
            else:
                receipt=history[value["step"]]
                if receipt["report"]["outcome"]!="passed":
                    raise ValueError(f"no passing evidence from {value['step']}")
            for key in value["field"].split("."):
                receipt=receipt[key]
            if receipt is None or receipt=="":
                raise ValueError(f"empty evidence for {value['field']}")
            return receipt
        return {k:resolve(v,history) for k,v in value.items()}
    if isinstance(value,list):
        return [resolve(v,history) for v in value]
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("receiver")
    parser.add_argument("state",type=Path)
    parser.add_argument("definition",type=Path)
    parser.add_argument("--once",action="store_true")
    parser.add_argument("--thread-public-key", type=Path, help="enable originating-thread opt-in on a disposable route")
    parser.add_argument("--automatic-disposable", action="store_true")
    parser.add_argument("--handoff-rehearsal", action="store_true", help="enable the fixed disposable handoff rehearsal")
    parser.add_argument("--batch-delivery", action="store_true")
    args=parser.parse_args()
    thread_token = os.environ.get("ASCIN_FLOW_THREAD_DELIVERY_TOKEN")
    if args.thread_public_key and not thread_token:
        parser.error("--thread-public-key requires ASCIN_FLOW_THREAD_DELIVERY_TOKEN")
    os.umask(0o077)
    setup = os.environ.get("ASCIN_BATCH_REHEARSAL_PROFILE")
    rehearsal = None
    if setup:
        if not args.batch_delivery or not args.automatic_disposable or args.receiver != "flow":
            parser.error("rehearsal provisioning requires the automatic disposable batch Flow route")
        from rehearsal_setup import Rehearsal
        from enroll import credential
        rehearsal = Rehearsal(Path(setup),args.core)
        rehearsal.local(args.state.resolve())
        flow_token = credential(rehearsal.keys,"flow-route")
        receiver_token = credential(rehearsal.keys,"flow-receiver")
        compiler_token = credential(rehearsal.keys,"flow-compile")
        delivery_token = credential(rehearsal.keys,"flow-native-delivery")
    else:
        flow_token = os.environ["ASCIN_FLOW_TOKEN"]
        receiver_token = os.environ["ASCIN_RECEIVER_TOKEN"]
        compiler_token = os.environ.get("ASCIN_FLOW_COMPILER_TOKEN")
        delivery_token = os.environ.get("ASCIN_FLOW_DELIVERY_TOKEN",flow_token)
    core = Client(args.core,flow_token)
    thread_public_key = args.thread_public_key
    thread_job = thread.JOB
    acceptance_job = acceptance_delivery = None
    fixture = args.state.parent/thread.DISPOSABLE_SETUP/"flow.json"
    if not thread_public_key and fixture.is_file():
        enrollment = json.loads(fixture.read_text())
        control = rehearsal.admin if rehearsal else core
        if enrollment["core"] != args.core.rstrip("/") or enrollment["hub"] != control.call("GET","/hub")["hub"]:
            parser.error("disposable callback enrollment belongs to another hub")
        thread_public_key = Path(enrollment["public_key"])
        thread_job = enrollment["scope_job"]
        thread_token = Path(enrollment["credential_file"]).read_text().strip()
        acceptance_job = enrollment["acceptance_job"]
        acceptance_token = Path(enrollment["acceptance_credential_file"]).read_text().strip()
        acceptance_delivery = Client(args.core, acceptance_token)
    thread_delivery = Client(args.core, thread_token) if thread_public_key else None
    receiver=Client(args.core+"/receivers/"+args.receiver,receiver_token)
    definition=json.loads(args.definition.read_text())
    if args.batch_delivery:
        definition=batch_route(definition)
    approver_token = os.environ.get("ASCIN_DISPOSABLE_APPROVER_TOKEN")
    if args.automatic_disposable:
        if (not (approver_token or setup)
                or definition["steps"].get("Deploy", {}).get("operation") != "maintenance.deploy.v1"):
            parser.error("automatic disposable requires a native maintenance route and its delegated approver")
        definition["automatic_disposable"] = True
    if args.handoff_rehearsal:
        if not args.automatic_disposable or args.batch_delivery or not definition.get("installed_checks"):
            parser.error("--handoff-rehearsal requires a dedicated automatic disposable patch route")
        definition["handoff_rehearsal"] = True
    import fcntl
    with open(str(args.state)+".lock","a") as lock, closing(open_store(args.state)) as db:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        compiler = Client(args.core, compiler_token) if compiler_token else None
        delivery = Client(args.core,delivery_token)
        flow = Flow(db, core, receiver, definition, delivery, compiler,
                    thread_delivery=thread_delivery, thread_public_key=thread_public_key, thread_job=thread_job,
                    acceptance_delivery=acceptance_delivery, acceptance_job=acceptance_job)
        if approver_token:
            flow.disposable_approver = Client(args.core, approver_token)
        utility_settings = [os.environ.get(name) for name in
                            ("ASCIN_UTILITY_MANAGER_TOKEN", "ASCIN_UTILITY_TESTER_TOKEN", "ASCIN_UTILITY_APPROVAL_KEY")]
        if not rehearsal and any(utility_settings):
            if not all(utility_settings) or utility_settings[0] == utility_settings[1]:
                parser.error("utility enrollment requires manager and independent tester tokens and an approval key")
            from utility_enrollment import Enrollment
            manager, tester, key = utility_settings
            flow.utility_enrollment = Enrollment(Client(args.core, manager), Client(args.core, tester), key)
        runtime_status = os.environ.get("ASCIN_FLOW_RUNTIME_STATUS")
        health_at=0
        while True:
            try:
                if time.monotonic()>=health_at or (rehearsal and rehearsal.changed()):
                    if rehearsal:
                        flow.utility_enrollment = rehearsal.reconcile(definition)
                        token = (rehearsal.keys/"flow-disposable-approver").read_text().strip()
                        flow.disposable_approver = Client(args.core, token)
                    flow.health()
                    flow.refresh_mediator_logging()
                    if runtime_status:
                        from runtime_install import health
                        health(__file__, Path(runtime_status), core.call("GET","/hub"), digest(definition))
                    health_at=time.monotonic()+25
                flow.receive()
                flow.tick()
                flow.flush_mediator_log()
                flow.publish_compact_status()
                if time.monotonic() >= flow._retirement_wake_at:
                    try:
                        job_retirement.wake(flow.retirement_policy)
                    except (OSError, ValueError, subprocess.SubprocessError) as error:
                        print(f"Job retirement wake pending: {error}", file=sys.stderr, flush=True)
                    flow._retirement_wake_at = time.monotonic() + 30
            except (URLError, TimeoutError, ConnectionError) as e:
                if args.once: raise
                print(f"Core communication: {e}",file=sys.stderr,flush=True)
                if rehearsal:
                    time.sleep(2)
            if args.once:break
            time.sleep(.2)


if __name__=="__main__":
    main()
