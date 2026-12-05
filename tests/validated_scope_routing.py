"""Isolated Flow routing and continuation fixtures using deterministic Core receipts."""
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "flow"))
from ascin_flow import Flow, digest, encode, open_store

ISSUE = "scope-change"
DEFINITION = json.loads((ROOT / "flow/patch-maintenance.json").read_text())
DEFINITION["installed_checks"] = False
DEFINITION["route_overrides"] = False
REVIEW = {
    "id": "prior-review", "report_id": "prior-review-report", "stage": "Reviewer",
    "report": {"outcome": "mediate", "detail": "Resolve the scope within independent review."},
    "exports": [{"id": "prior-check", "tool": "case.check.v1"}],
    "installed_patch": {"invocation": "retained-patch"},
}
PROPOSAL = {
    "action": "scope_change", "next_stage": "Tester", "return_stage": "Reviewer",
    "work": "Verify the retained candidate.", "reason": "Preserve the reviewed source.",
    "evidence": ["prior-check", "prior-review-report"], "work_kind": "verify_unchanged",
}
OWNER_PROPOSAL = {
    **PROPOSAL, "revised_criteria": ["Confirm the exact candidate still passes."],
    "outstanding_checks": ["Observe the same case after restart."],
}


class Core:
    def __init__(self):
        self.requests = {}
        self.proposal = PROPOSAL
        self.receipts = {REVIEW["id"]: {"awaiting_owner": False, "continuation": None}}

    def call(self, method, path, body=None):
        resource, occurrence = path.strip("/").split("/")
        assert resource == "occurrences"
        if method == "PUT" and occurrence not in self.requests:
            self.requests[occurrence] = copy.deepcopy(body)
            detail = encode(self.proposal)
            report = occurrence + "-report"
            mediator = body["role"] == DEFINITION["steps"]["Mediator"]["role"]
            receipt = {
                "id": occurrence, "role": body["role"], "awaiting_owner": False,
                "issue": body["issue"], "definition": body["definition"],
                "continuation": None, "state": "succeeded", "report_id": report,
                "report": {"outcome": "passed", "detail": detail},
                "exports": [] if mediator else [
                    {"id": "verification-check", "tool": "case.check.v1"},
                    {"id": "verification-recipe", "tool": "artifact.put.v1"},
                ],
            }
            self.receipts[occurrence] = receipt
        return copy.deepcopy(self.receipts[occurrence])


class Routing(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "flow.sqlite"
        self.addCleanup(lambda: self.db.close())
        self.core = Core()
        self.restart()
        self.db.execute(
            "INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail,parent) "
            "VALUES(?,?,?,?,?,'Mediator',1,'running','',?)",
            (ISSUE, "pinned-job", "Verify a retained change", encode(DEFINITION), digest(DEFINITION), REVIEW["id"]))
        self.db.execute("INSERT INTO steps VALUES(?,0,'Reviewer','{}',?)", (ISSUE, encode(REVIEW)))
        self.db.execute("INSERT INTO case_decisions VALUES(?, 'earlier-gate', 0, 'Retain review')", (ISSUE,))
        self.db.commit()

    def restart(self):
        if hasattr(self, "db"):
            self.db.close()
        self.db = open_store(self.path)
        self.flow = Flow(self.db, self.core, None, DEFINITION, None, thread_delivery=object())

    def issue(self):
        return self.db.execute("SELECT * FROM issues").fetchone()

    def advance(self, proposal=None):
        if proposal is not None:
            self.core.proposal = proposal
        self.flow.advance(self.issue())
        return self.flow.describe(self.issue())

    def answer(self, gate, choice, binding=None):
        expected = gate["binding"]
        self.core.receipts[expected["gate"]]["continuation"] = encode({**(binding or expected), "choice": choice})

    def test_restart_still_recovers_parent_bound_legacy_decision(self):
        legacy = {"parent":"legacy-gate", "instructions":encode({"owner_decision":"Continue legacy work"})}
        self.db.execute("UPDATE steps SET input=? WHERE issue=? AND position=0", (encode(legacy), ISSUE))
        self.db.commit()
        self.restart()
        expected = [
            {"parent":"earlier-gate", "decision":"Retain review"},
            {"parent":"legacy-gate", "decision":"Continue legacy work"},
        ]
        self.assertEqual(self.flow.case_decisions(ISSUE), expected)
        self.restart()
        self.assertEqual(self.flow.case_decisions(ISSUE), expected)

    def test_delegated_verification_uses_dispatch_contract_and_review(self):
        status = self.advance(PROPOSAL)
        self.assertEqual((status["state"], status["stage"]), ("running", "Tester"))
        dispatch = next(iter(self.core.requests.values()))
        control = dispatch.get("individual_context", json.loads(dispatch["instructions"]))
        contract = control["scope_change_contract"]
        self.assertEqual(contract["action"], "scope_change")
        self.assertEqual(contract["allowed_destinations"], {"Coder": [None], "Tester": [None, "Reviewer"]})
        self.assertIn("return_stage", contract["required"])
        self.assertEqual(contract["case_state"]["parent"], REVIEW["id"])
        self.assertEqual(status["steps"][0]["receipt"], REVIEW)
        self.assertEqual(status["case_sources"]["owner_decisions"], [
            {"parent": "earlier-gate", "decision": "Retain review"}])
        self.assertEqual(self.advance()["stage"], "Reviewer")

    def test_approval_restart_and_duplicate_poll_have_one_dispatch(self):
        self.db.execute("INSERT INTO originating_threads VALUES(?,'{}')", (ISSUE,))
        self.db.commit()
        pending = self.advance(OWNER_PROPOSAL)
        gate = pending["scope_change_gate"]
        self.assertEqual((pending["stage"], pending["state"]), ("Mediator", "waiting"))
        self.assertNotIn("applied_scope", pending)
        self.assertEqual(gate["choices"], ["approve", "request_revision", "cancel"])
        for stage in ("Reviewer", "Acceptor", "AcceptProduction"):
            self.assertIn(stage, gate["expected_remaining_checks"]["pinned_stages"])
        outbox = json.loads(self.db.execute("SELECT body FROM originating_thread_outbox").fetchone()[0])
        self.assertEqual(outbox["evidence"], gate["proposal"]["evidence"])
        self.assertIn(encode(gate), outbox["question"])
        self.restart()
        self.assertEqual(self.advance()["scope_change_gate"], gate)
        self.assertEqual(len(self.core.requests), 1)
        self.answer(gate, "approve")
        waiting_snapshot = self.issue()
        self.restart()
        settled = self.advance()
        self.assertEqual(settled["applied_scope"]["revised_criteria"], OWNER_PROPOSAL["revised_criteria"])
        self.assertEqual(settled["applied_scope"]["outstanding_checks"], OWNER_PROPOSAL["outstanding_checks"])
        self.flow.advance(waiting_snapshot)
        self.assertEqual(len(settled["case_sources"]["owner_decisions"]), 2)
        self.assertEqual({decision["parent"] for decision in settled["case_sources"]["owner_decisions"]},
                         {"earlier-gate", gate["binding"]["gate"]})
        self.assertEqual(self.db.execute("SELECT count(*) FROM case_decisions").fetchone()[0], 2)
        self.restart()
        tester_snapshot = self.issue()
        self.assertEqual(self.advance()["stage"], "Reviewer")
        self.flow.advance(tester_snapshot)
        self.assertEqual(len(self.core.requests), 2)
        self.assertEqual(self.issue()["job"], "pinned-job")
        self.assertEqual(self.issue()["digest"], digest(DEFINITION))

    def test_revision_rejects_old_approval_then_cancels(self):
        first = self.advance(OWNER_PROPOSAL)["scope_change_gate"]
        self.answer(first, "request_revision")
        self.assertEqual(self.advance()["stage"], "Mediator")
        proposal = {**OWNER_PROPOSAL, "work": "Verify the candidate and its receipt."}
        second_status = self.advance(proposal)
        second = second_status["scope_change_gate"]
        request = self.core.requests[second["binding"]["gate"]]
        inline = json.loads(request["instructions"])
        context = request.get("individual_context", request.get("handoff_overflow", inline))
        self.assertEqual(context["scope_change_revision"], first)
        self.answer(second, "approve", first["binding"])
        self.restart()
        self.assertEqual(self.advance()["state"], "waiting")
        self.answer(second, "cancel")
        cancelled = self.advance()
        self.assertEqual(cancelled["state"], "cancelled")
        self.assertEqual(cancelled["steps"][0]["receipt"], REVIEW)
        self.assertNotIn("applied_scope", cancelled)
        self.assertTrue(all("mediation_route" not in step["receipt"] for step in cancelled["steps"]))
        self.assertEqual(len(self.core.requests), 2)

    def test_invalid_route_and_receipt_leave_same_case_correctable(self):
        status = self.advance({**PROPOSAL, "next_stage": "Deploy", "evidence": ["another-case"]})
        failure = status["steps"][-1]["receipt"]["mediation_route_error"]
        self.assertIn("next_stage", failure)
        self.assertIn("evidence[0]", failure)
        self.assertEqual((status["state"], status["stage"]), ("running", "Mediator"))
        self.assertEqual(self.advance(PROPOSAL)["stage"], "Tester")
        request = list(self.core.requests.values())[-1]
        instructions = request.get("individual_context", json.loads(request["instructions"]))
        self.assertEqual(instructions["mediation_route_error"], failure)

    def test_migration_resumes_only_the_legacy_routing_rejection(self):
        self.advance({**PROPOSAL, "next_stage": "Deploy"})
        self.advance({**PROPOSAL, "next_stage": "Deploy"})
        with self.db:
            self.db.execute("UPDATE issues SET state='blocked'")
            earlier = dict(self.issue())
            history = [tuple(row) for row in self.db.execute("SELECT * FROM steps ORDER BY position")]
            cols = ",".join(earlier)
            self.db.execute(f"INSERT INTO issues({cols}) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                            (*("unrelated" if key == "id" else value for key, value in earlier.items()),))
        self.restart()
        resumed = self.db.execute("SELECT * FROM issues WHERE id=?", (ISSUE,)).fetchone()
        self.assertEqual(dict(resumed), {**earlier, "state": "running"})
        self.assertEqual(history, [tuple(row) for row in self.db.execute("SELECT * FROM steps ORDER BY position")])
        self.assertEqual(self.db.execute("SELECT state FROM issues WHERE id='unrelated'").fetchone()[0], "blocked")


if __name__ == "__main__":
    unittest.main(verbosity=2)
