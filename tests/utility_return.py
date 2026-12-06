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

    def test_utility_repair_request_retains_original_and_new_identity(self):
        from installed_checks import utility_requests
        request = {"utility":"utility.compare.v2", "repairs":"utility.compare.v1",
                   "issue":"case", "assertion":"same", "purpose":"Repair missing field comparison"}
        self.assertEqual(utility_requests([request], "case", ["same"]), [request])
        for original in (None, "utility.compare.v2", "../outside", "utility.invalid"):
            with self.subTest(original=original), self.assertRaises(ValueError):
                utility_requests([{**request, "repairs":original}], "case", ["same"])

    def test_structured_individual_selection_keeps_approved_assertion_boundaries(self):
        from installed_checks import utility_requests
        request = {"utility":"utility.compare.v1", "issue":"case", "assertion":"first", "purpose":"Compare both observations",
                   "dependencies":[{"issue":"case","assertions":["first","second"]}]}
        self.assertEqual(utility_requests([request], "case", ["first","second"]), [request])
        for selected in (None, [], [{"issue":"other","assertions":["first"]}],
                         [{"issue":"case","assertions":["first","first"]}],
                         [{"issue":"case","assertions":["unapproved"]}],
                         [{"issue":"case","assertions":["second"]}],
                         [{"issue":"case","assertions":[{}]}]):
            with self.subTest(selected=selected), self.assertRaises(ValueError):
                utility_requests([{**request,"dependencies":selected}], "case", ["first","second"])

    def test_tester_retains_request_under_approved_obligation(self):
        request = {"utility":"utility.compare.v1", "issue":"case", "assertion":"same",
                   "purpose":"Compare broker supplied values"}
        history = [{"installed_baseline":{"regression":{"invocation":"baseline"}},
                    "batch_acceptance":{"mediator":{"report":"approval"}, "plan":{"assertions":["same"]}}}]
        result = {"report":{"outcome":"passed", "detail":json.dumps({"utility_requests":[request]})}}
        with patch("ascin_flow.installed.regression_digests", return_value=[]), \
             patch("ascin_flow.installed.program_reference", return_value=None):
            Flow.settle_installed_stage("Tester", history, result, issue="case")
        self.assertEqual(result["installed_tester"]["batch_acceptance"]["utility_requests"], [request])
        request["assertion"] = "unapproved"
        result = {"report":{"outcome":"passed", "detail":json.dumps({"utility_requests":[request]})}}
        with patch("ascin_flow.installed.regression_digests", return_value=[]), \
             patch("ascin_flow.installed.program_reference", return_value=None):
            with self.assertRaisesRegex(ValueError, "approved assertion"):
                Flow.settle_installed_stage("Tester", history, result, issue="case")

    def test_multiple_tester_tools_survive_return_with_original_case_binding(self):
        plan = {"mediator":{"report":"approval"}, "plan":{"assertions":["first", "second"]}}
        history = [{"installed_baseline":{"regression":{"invocation":"baseline"}}, "batch_acceptance":plan}]
        first = {"issue":"case", "assertion":"first", "utility":"utility.first.v1", "purpose":"Compare receipt fields"}
        second = {**first, "assertion":"second", "utility":"utility.second.v2"}

        def settle(detail):
            result = {"report":{"outcome":"passed", "detail":json.dumps(detail)}}
            Flow.settle_installed_stage("Tester", history, result, issue="case")
            return result

        with patch("ascin_flow.installed.regression_digests", return_value=[]), \
             patch("ascin_flow.installed.program_reference", return_value=None):
            history.append(settle({"utility_requests":[first, second]}))
            self.assertEqual(settle({})["installed_tester"]["batch_acceptance"]["utility_requests"], [first, second])
            for requests in ([first, {**second, "issue":"another-case"}], [first, first],
                             [{**first, "utility":"utility.invalid"}], [{**first, "purpose":"a"*1025}]):
                with self.subTest(requests=requests), self.assertRaises(ValueError):
                    settle({"utility_requests":requests})


if __name__ == "__main__":
    unittest.main()
