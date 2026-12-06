"""Focused B05 source test of the receiver ledger and Core's durable SQL transition."""
import copy
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import Mock

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "flow"))
from native_batch import BatchTargets


class SourceDisposition(unittest.TestCase):
    def test_later_delivery_accounts_for_each_delta_and_exact_member(self):
        receiver = object.__new__(BatchTargets)
        receiver.core = Mock()
        commit, artifact = "a" * 40, "b" * 64
        history = {"id": "old", "stage": "recovered", "members": [
            {"issue": "one"}, {"issue": "two"}], "proof": {
            "source_disposition": {"deltas": {
                "delta-one": {"id": "delta-one", "status": "unresolved",
                              "issue": "one", "commit": "1" * 40},
                "delta-two": {"id": "delta-two", "status": "resolved",
                              "issue": "two", "commit": "2" * 40}}}}}
        receiver.core.call.return_value = [copy.deepcopy(history)]
        inputs = {"source": commit, "artifact_sha256": artifact,
                  "disposable_verification": "verify", "combined_acceptance": "accept"}
        batch = {"id": "later", "members": [
            {"issue": "one", "publication": {"commit": "1" * 40}},
            {"issue": "fix-two", "publication": {"commit": "3" * 40}}],
            "proof": {"verify": {"result": {"member_results": {
                "one": {"passed": True, "regression": "rerun-one"},
                "fix-two": {"passed": True, "regression": "rerun-fix", "deferred": True}}}},
                "review": {"report": "independent-review", "outcome": {"outcome": "passed",
                    "detail": json.dumps({"source_compensations":{"delta-two":{
                        "issue":"fix-two","commit":"3" * 40,"candidate":commit}}})}},
                "program_results": {"fix-two": {"state": "succeeded", "verification": "verify"}}}}
        plan = {"commit": commit, "artifact_sha256": artifact,
                "verification": "verify", "combined_acceptance": "accept",
                "deltas": {
                    "delta-one": {"batch": "old", "issue": "one", "mode": "retain",
                                  "commit": "1" * 40, "review": "independent-review"},
                    "delta-two": {"batch": "old", "issue": "fix-two", "mode": "compensate",
                                  "commit": "3" * 40, "review": "independent-review"}}}
        for change in ("unaccounted", "missing-delta", "other-candidate", "other-verification",
                       "wrong-member", "missing-review", "missing-link", "failed-regression", "missing-program"):
            candidate = copy.deepcopy(batch)
            candidate["proof"]["source_reconciliation"] = copy.deepcopy(plan)
            reconciliation = candidate["proof"]["source_reconciliation"]
            if change == "unaccounted":
                candidate["proof"].pop("source_reconciliation")
            elif change == "missing-delta":
                reconciliation["deltas"].pop("delta-two")
            elif change == "other-candidate":
                reconciliation["commit"] = "4" * 40
            elif change == "other-verification":
                reconciliation["verification"] = "unrelated"
            elif change == "wrong-member":
                reconciliation["deltas"]["delta-one"]["issue"] = "fix-two"
            elif change == "missing-review":
                candidate["proof"]["review"]["outcome"]["outcome"] = "failed"
            elif change == "missing-link":
                candidate["proof"]["review"]["outcome"]["detail"] = "{}"
            elif change == "failed-regression":
                candidate["proof"]["verify"]["result"]["member_results"]["one"]["passed"] = False
            else:
                candidate["proof"]["program_results"]["fix-two"]["verification"] = "unrelated"
            with self.subTest(change=change), self.assertRaises(ValueError):
                receiver.require_source_reconciliation(inputs, candidate)
        batch["proof"]["source_reconciliation"] = plan
        receiver.require_source_reconciliation(inputs, batch)
        self.assertEqual(receiver.core.call.return_value, [history])

        # Only subsequent exact accepted production evidence closes obligations.
        accepted = {"id": "later", "stage": "accepted", "proof": {
            "source_reconciliation": plan, "publish": {"result": {
                "new": commit, "artifact_sha256": artifact, "disposable_verification": "verify",
                "combined_acceptance": "accept"}},
            "production": {"commit": commit, "artifact_sha256": artifact, "generation": 20},
            "acceptances": {issue: {"report": {"outcome": "passed"}, "generation": 20,
                                    "artifact_sha256": artifact} for issue in ("one", "fix-two")}}}
        receiver.core.call.return_value = [history, accepted]
        receiver.require_source_reconciliation(inputs, {"proof": {}})
        accepted["proof"]["acceptances"]["one"]["generation"] = 19
        with self.assertRaises(ValueError):
            receiver.require_source_reconciliation(inputs, {"proof": {"verify": {"result": {}}}})

    def test_individual_delta_resolution_and_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = object.__new__(BatchTargets)
            target.ledger = root
            batch = {"id": "attempt", "request": {"batch_job": "draft", "revision": 2},
                     "proof": {"publish": {"id": "publish", "result": {
                         "old": "1" * 40, "new": "2" * 40, "artifact_sha256": "a" * 64}}},
                     "members": [{"issue": "one", "placement": 1,
                                  "publication": {"commit": "3" * 40},
                                  "case_manifest": {"sha256": "c" * 64}},
                                 {"issue": "two", "placement": 2,
                                  "publication": {"commit": "4" * 40},
                                  "case_manifest": {"sha256": "d" * 64}}]}
            selected = {"release": "prior", "commit": "1" * 40,
                        "artifact_sha256": "b" * 64, "generation": 9}
            initial = target.retain_source_disposition("recovery", batch, "restored", selected)
            record = initial["source_disposition"]
            delta1, delta2 = sorted(record["deltas"], key=lambda key: record["deltas"][key]["issue"])
            self.assertNotEqual(delta1, delta2)
            self.assertEqual(record["deltas"][delta1]["status"], "unresolved")
            self.assertEqual(record["deltas"][delta2]["status"], "unresolved")
            self.assertEqual(record["deltas"][delta1]["commit"], batch["members"][0]["publication"]["commit"])
            self.assertEqual(record["deltas"][delta2]["commit"], batch["members"][1]["publication"]["commit"])
            self.assertEqual(record["deltas"][delta1]["id"], delta1)
            path = root / "attempt" / "source-disposition-recovery.json"
            receipt_bytes = path.read_bytes()
            proof = {"source_disposition": copy.deepcopy(record), "publish": batch["proof"]["publish"],
                     "recoveries": {"initial": initial}}
            db_path = root / "core.db"
            schema = (PROJECT / "src/production_batch.sql").read_text()
            transition = (PROJECT / "src/source_delta_resolution.sql").read_text()
            decision = {"request": "decision", "decision": "reviewed source disposition"}
            db = sqlite3.connect(db_path)
            db.executescript(schema)
            db.execute("INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof)"
                       "VALUES(?,?,?,1,1,'recovered',?)",
                       (batch["id"], json.dumps(batch["request"]), json.dumps(batch["members"]), json.dumps(proof)))
            db.commit()
            def execute(delta, resolution):
                return db.execute(transition, {"1": batch["id"], "2": delta,
                                               "3": json.dumps(resolution)}).rowcount
            self.assertEqual(execute(delta1, decision), 1)
            db.commit()
            expected = copy.deepcopy(proof)
            expected["source_disposition"]["deltas"][delta1].update({"status": "resolved", "resolution": decision})
            stored = db.execute("SELECT proof FROM production_batches").fetchone()[0]
            self.assertEqual(json.loads(stored), expected)
            self.assertEqual(execute(delta1, decision), 0)
            self.assertEqual(execute(delta1, {**decision, "decision": "different"}), 0)
            self.assertEqual(execute("delta-unknown", decision), 0)
            db.commit()
            db.close()

            replacement = object.__new__(BatchTargets)
            replacement.ledger = root
            self.assertEqual(replacement.retain_source_disposition("recovery", batch, "restored", selected), initial)
            self.assertEqual(path.read_bytes(), receipt_bytes)
            db = sqlite3.connect(db_path)
            self.assertEqual(db.execute("SELECT proof FROM production_batches").fetchone()[0], stored)
            self.assertEqual(execute(delta1, decision), 0)
            self.assertEqual(db.execute("SELECT proof FROM production_batches").fetchone()[0], stored)
            db.close()


if __name__ == "__main__":
    unittest.main()
