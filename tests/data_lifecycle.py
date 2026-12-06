"""Consumer barriers for automatic case and batch retirement."""
import json
from pathlib import Path
import sqlite3
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from data_lifecycle import analyze, eligible_jobs


class Lifecycle(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.executescript("""
            CREATE TABLE jobs(id TEXT PRIMARY KEY);
            CREATE TABLE calls(id TEXT,job TEXT,state TEXT,tool TEXT);
            CREATE TABLE cancelled_jobs(job TEXT);
            CREATE TABLE production_eligibility(issue TEXT);
            CREATE TABLE production_batches(id TEXT,request TEXT,members TEXT,stage TEXT,proof TEXT);
            CREATE TABLE batch_drafts(job TEXT,attempt TEXT);
            CREATE TABLE batch_placements(issue TEXT,job TEXT,removed_revision INTEGER);
            INSERT INTO jobs VALUES('member-a'),('member-b'),('batch-job');
            INSERT INTO calls VALUES('a','member-a','succeeded','flow.start.v1'),
                                    ('b','member-b','succeeded','flow.start.v1');
            INSERT INTO production_eligibility VALUES('a'),('b');
        """)
        self.flow = sqlite3.connect(":memory:")
        self.flow.execute("CREATE TABLE issues(id TEXT,job TEXT,state TEXT)")

    def tearDown(self):
        self.db.close()
        self.flow.close()

    def batch(self, name, job, stage):
        self.db.execute("INSERT INTO production_batches VALUES(?,?,?,?,?)", (
            name, json.dumps({"batch_job": job}), json.dumps([{"issue": "a"}, {"issue": "b"}]), stage, "{}"))

    def test_individual_acceptance_releases_resources_but_keeps_batch_inputs(self):
        entry = analyze(self.db, self.flow)["jobs"][1]
        self.assertEqual(entry["job"], "member-a")
        self.assertTrue(entry["cache_cleanup"])
        self.assertFalse(entry["resource_cleanup"])
        self.assertFalse(entry["retire"])
        self.assertEqual(entry["holds"][0]["consumer"], "pending-batcher")

    def test_batch_test_acceptance_keeps_deployment_inputs(self):
        self.batch("batch", "batch-job", "publication-readiness")
        result = analyze(self.db, self.flow)
        self.assertTrue(result["batches"][0]["cache_cleanup"])
        self.assertFalse(result["batches"][0]["resource_cleanup"])
        self.assertEqual(eligible_jobs(self.db, self.flow), set())

    def test_delivery_preserves_history_and_batch_cancel_does_not_cancel_members(self):
        self.batch("batch", "batch-job", "accepted")
        self.assertEqual(eligible_jobs(self.db, self.flow), set())
        self.assertTrue(all(row["cache_cleanup"] for row in analyze(self.db, self.flow)["jobs"]))
        self.db.execute("UPDATE production_batches SET stage='queued'")
        self.db.execute("INSERT INTO cancelled_jobs VALUES('batch-job')")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job"})
        self.assertEqual(list(self.db.execute("SELECT job FROM cancelled_jobs")), [("batch-job",)])
        self.db.execute("INSERT INTO cancelled_jobs VALUES('member-b')")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"member-b", "batch-job"})

    def test_other_batch_and_unknown_effect_keep_only_the_required_member(self):
        self.batch("done", "batch-job", "accepted")
        self.db.execute("INSERT INTO production_batches VALUES(?,?,?,?,?)", (
            "other", "{}", '[{"issue":"a"}]', "queued", "{}"))
        self.db.executemany("INSERT INTO cancelled_jobs VALUES(?)", [("batch-job",), ("member-a",), ("member-b",)])
        self.db.execute("INSERT INTO calls VALUES('unknown','member-b','interrupted','write.v1')")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job"})
        self.db.execute("UPDATE calls SET state='succeeded' WHERE id='unknown'")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job", "member-b"})

    def test_canceled_batch_keeps_effect_consumers_until_exact_reconciliation(self):
        self.batch("batch", "batch-job", "rejected")
        self.db.execute("ALTER TABLE production_batches ADD COLUMN detail TEXT DEFAULT ''")
        self.db.executemany("INSERT INTO cancelled_jobs VALUES(?)", [("batch-job",), ("member-a",)])
        request = json.dumps({"batch_job": "batch-job", "expected_main": "b" * 40})
        detail = "selected issue cancelled before production dispatch"
        cases = [
            ("cancelled-publication", {}),
            ("rejected", {"cancelled_publication": {"held": True}}),
            ("rejected", {"cancelled_preparation": {"held": True}}),
            ("rejected", {"publish": {"id": "original"}}),
            ("rejected", {"accept_combined": {"report": "accepted"}}),
            ("rejected", {"prepare": {"id": "original"}}),
        ]
        for stage, proof in cases:
            with self.subTest(stage=stage, proof=proof):
                self.db.execute("UPDATE production_batches SET stage=?,request=?,proof=?,detail=?",
                                (stage, request, json.dumps(proof), detail))
                first = analyze(self.db, self.flow)
                self.assertEqual(first, analyze(self.db, self.flow))
                self.assertEqual(eligible_jobs(self.db, self.flow), set())
                self.assertFalse(first["batches"][0]["cache_cleanup"])
                self.assertTrue(all(not row["cache_cleanup"] for row in first["jobs"]))
                # Explicit non-held receipts suppress legacy adoption even while
                # the old cancellation detail and frozen inputs remain.
                resolved = {**proof, "cancelled_publication": {"held": False},
                            "cancelled_preparation": {"held": False}}
                self.db.execute("UPDATE production_batches SET stage='rejected',proof=?", (json.dumps(resolved),))
                self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job", "member-a"})

    def test_unresolved_source_disposition_retains_only_its_operational_batch(self):
        self.batch("batch", "batch-job", "recovered")
        self.db.executemany("INSERT INTO cancelled_jobs VALUES(?)", [("batch-job",), ("member-a",)])
        proof = {"source_disposition": {"deltas": {"delta-one": {"status": "unresolved"},
                                                  "delta-two": {"status": "resolved"}}}}
        self.db.execute("UPDATE production_batches SET proof=?", (json.dumps(proof),))
        self.assertEqual(eligible_jobs(self.db, self.flow), {"member-a"})
        result = analyze(self.db, self.flow)
        self.assertTrue(result["batches"][0]["cache_cleanup"])
        self.assertTrue(all(row["cache_cleanup"] for row in result["jobs"]))
        proof["source_disposition"]["deltas"]["delta-one"]["status"] = "resolved"
        self.db.execute("UPDATE production_batches SET proof=?", (json.dumps(proof),))
        self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job", "member-a"})

    def test_shared_job_with_open_child_is_held_until_explicit_cancel(self):
        self.batch("done", "batch-job", "accepted")
        self.flow.execute("INSERT INTO issues VALUES('utility-child','member-a','waiting')")
        self.assertNotIn("member-a", eligible_jobs(self.db, self.flow))
        self.db.execute("INSERT INTO cancelled_jobs VALUES('member-a')")
        self.assertIn("member-a", eligible_jobs(self.db, self.flow))

    def test_open_draft_and_restart_are_deterministic(self):
        self.batch("done", "batch-job", "accepted")
        self.db.execute("INSERT INTO batch_drafts VALUES('another-draft',NULL)")
        self.db.execute("INSERT INTO batch_placements VALUES('a','another-draft',NULL)")
        self.db.execute("INSERT INTO cancelled_jobs VALUES('member-a')")
        self.assertNotIn("member-a", eligible_jobs(self.db, self.flow))
        before = analyze(self.db, self.flow)
        self.assertEqual(before, analyze(self.db, self.flow))

    def test_policy_analysis_never_rewrites_acceptance_or_invents_cancellation(self):
        self.batch("done", "batch-job", "accepted")
        self.flow.execute("INSERT INTO issues VALUES('accepted-case','member-a','accepted')")
        before = list(self.db.iterdump()), list(self.flow.iterdump())
        result = analyze(self.db, self.flow)
        self.assertFalse(any(row["retire"] or row["resource_cleanup"] for row in result["jobs"]))
        self.assertEqual(before, (list(self.db.iterdump()), list(self.flow.iterdump())))

    def test_canceled_origin_keeps_unsettled_role_job_and_child_effect(self):
        self.db.executescript("CREATE TABLE occurrences(id,issue); CREATE TABLE assignment_calls(invocation,assignment); "
            "INSERT INTO jobs VALUES('work-role'); INSERT INTO cancelled_jobs VALUES('member-a'); "
            "INSERT INTO calls VALUES('role','work-role','succeeded','agent.provision.v1'),"
            "('write','work-role','interrupted','write.v1'); INSERT INTO occurrences VALUES('role','a'); "
            "INSERT INTO assignment_calls VALUES('write','role');")
        self.assertNotIn('member-a', eligible_jobs(self.db, self.flow))
        self.db.execute("UPDATE calls SET state='cancelled' WHERE id='write'")
        self.assertIn('member-a', eligible_jobs(self.db, self.flow))

    def test_cancellation_withdraws_owner_questions_without_claiming_delivery(self):
        self.db.execute("INSERT INTO cancelled_jobs VALUES('member-a')")
        self.flow.executescript("CREATE TABLE originating_thread_outbox(packet,issue,job,sent); "
            "INSERT INTO issues VALUES('a','member-a','accepted'); "
            "INSERT INTO originating_thread_outbox VALUES('question','a','owner-notice-service',0);")
        self.assertIn('member-a', eligible_jobs(self.db, self.flow))
        self.assertEqual(self.flow.execute('SELECT sent FROM originating_thread_outbox').fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
