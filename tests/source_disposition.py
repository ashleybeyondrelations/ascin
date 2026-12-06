"""Focused B05 source test of the receiver ledger and Core's durable SQL transition."""
import copy
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "flow"))
from native_batch import BatchTargets


class SourceDisposition(unittest.TestCase):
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
