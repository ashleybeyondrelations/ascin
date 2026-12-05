"""Flow queues only Core-authorized cancellation and wakes after acknowledgement."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "flow"))
import job_retirement


class Queue(unittest.TestCase):
    def test_claim_authority_is_required(self):
        work = {"id": "request-one", "input": {"job": "cancelled-job"}}
        with self.assertRaisesRegex(ValueError, "Core-authorized"):
            job_retirement.enqueue(work, None)
        work["retirement_request"] = {"job": "other-job", "cancelled": True, "actor": "operator"}
        with self.assertRaises(ValueError):
            job_retirement.enqueue(work, None)

    def test_private_durable_request_replays_before_independent_wake(self):
        with tempfile.TemporaryDirectory() as temp:
            host = Path(temp)
            (host / "host.json").write_text(json.dumps({"repository": str(PROJECT)}))
            policy = host / "policy.json"
            policy.write_text(json.dumps({"version": 1, "host": str(host), "source": str(PROJECT)}))
            policy.chmod(0o600)
            work = {"id": "request-one", "input": {"job": "cancelled-job"},
                    "retirement_request": {"job": "cancelled-job", "cancelled": True, "actor": "operator"}}
            with patch.object(job_retirement.subprocess, "run") as process:
                first = job_retirement.enqueue(work, policy)
                self.assertEqual(job_retirement.enqueue(work, policy), first)
                process.assert_not_called()
                job_retirement.wake(policy)
                self.assertEqual(process.call_count, 1)
            record = host / "flow/job-retirements" / (first["request"] + ".json")
            self.assertEqual(record.stat().st_mode & 0o077, 0)
            self.assertEqual(json.loads(record.read_text())["job"], "cancelled-job")
            work["input"]["job"] = "different"
            work["retirement_request"]["job"] = "different"
            with self.assertRaisesRegex(ValueError, "identity changed"):
                job_retirement.enqueue(work, policy)
            policy.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "private"):
                job_retirement.enqueue(work, policy)


if __name__ == "__main__":
    unittest.main()
