"""Exact reviewed utility enrollment and retained Tester obligations."""
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"flow"))
from ascin_flow import Flow, digest
from utility_enrollment import Enrollment


class UtilityReturn(unittest.TestCase):
    def test_enrollment_requires_exact_reviewed_revision(self):
        proposal = {"definition":{"id":"utility.compare.v1"}, "commit":"reviewed", "check_receipt":"check"}
        revision = "enroll-utility-"+digest(["child", "check"])[:26]+"-publish"
        for selected in ({"revision":"other", "commit":"reviewed"},
                         {"revision":revision, "commit":"other"}):
            enrollment = Enrollment.__new__(Enrollment)
            enrollment.manager = Mock()
            enrollment.manager.call.side_effect = [proposal, {"utility.compare.v1":{"implementation":selected}}]
            with self.assertRaisesRegex(ValueError, "reviewed revision"):
                enrollment.advance("child")
        enrollment.manager.call.side_effect = [proposal, {"utility.compare.v1":{"implementation":{
            "revision":revision,"commit":"reviewed"}}}]
        self.assertEqual(enrollment.advance("child")["revision"], revision)
        self.assertEqual(enrollment.manager.call.call_args.args[0], "GET")

    def test_tester_retains_request_under_approved_obligation(self):
        request = {"utility":"utility.compare.v1", "issue":"case", "assertion":"same",
                   "purpose":"Compare broker supplied values"}
        history = [{"installed_baseline":{"regression":{"invocation":"baseline"}},
                    "batch_acceptance":{"mediator":{"report":"approval"}, "plan":{"assertions":["same"]}}}]
        result = {"report":{"outcome":"passed", "detail":json.dumps({"utility_requests":[request]})}}
        with patch("ascin_flow.installed.regression_digests", return_value=[]), \
             patch("ascin_flow.installed.program_reference", return_value=None):
            Flow.settle_installed_stage("Tester", history, result)
        self.assertEqual(result["installed_tester"]["batch_acceptance"]["utility_requests"], [request])
        request["assertion"] = "unapproved"
        result = {"report":{"outcome":"passed", "detail":json.dumps({"utility_requests":[request]})}}
        with patch("ascin_flow.installed.regression_digests", return_value=[]), \
             patch("ascin_flow.installed.program_reference", return_value=None):
            with self.assertRaisesRegex(ValueError, "approved assertion"):
                Flow.settle_installed_stage("Tester", history, result)


if __name__ == "__main__":
    unittest.main()
