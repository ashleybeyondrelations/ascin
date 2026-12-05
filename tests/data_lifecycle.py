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
        self.assertTrue(entry["resource_cleanup"])
        self.assertFalse(entry["retire"])
        self.assertEqual(entry["holds"][0]["consumer"], "pending-batcher")

    def test_batch_test_acceptance_keeps_deployment_inputs(self):
        self.batch("batch", "batch-job", "publication-readiness")
        result = analyze(self.db, self.flow)
        self.assertTrue(result["batches"][0]["resource_cleanup"])
        self.assertEqual(eligible_jobs(self.db, self.flow), set())

    def test_delivery_and_cancel_walk_every_member(self):
        self.batch("batch", "batch-job", "accepted")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"member-a", "member-b", "batch-job"})
        self.db.execute("UPDATE production_batches SET stage='queued'")
        self.db.execute("INSERT INTO cancelled_jobs VALUES('batch-job')")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"member-a", "member-b", "batch-job"})

    def test_other_batch_and_unknown_effect_keep_only_the_required_member(self):
        self.batch("done", "batch-job", "accepted")
        self.db.execute("INSERT INTO production_batches VALUES(?,?,?,?,?)", (
            "other", "{}", '[{"issue":"a"}]', "queued", "{}"))
        self.db.execute("INSERT INTO calls VALUES('unknown','member-b','interrupted','write.v1')")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job"})
        self.db.execute("UPDATE calls SET state='succeeded' WHERE id='unknown'")
        self.assertEqual(eligible_jobs(self.db, self.flow), {"batch-job", "member-b"})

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
        self.assertNotIn("member-a", eligible_jobs(self.db, self.flow))
        before = analyze(self.db, self.flow)
        self.assertEqual(before, analyze(self.db, self.flow))


if __name__ == "__main__":
    unittest.main()
