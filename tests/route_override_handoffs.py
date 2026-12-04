"""P3-08.8 local handoff measurements; no provider or live services.

Run: python3 -ISB tests/route_override_handoffs.py
The callbacks deliberately allow a case-owned routing fixture to supply its real
receipt inspection and source read. Timings cover local operations only.
"""
import copy
import json
from pathlib import Path
import sys
from time import perf_counter_ns
import unittest

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "flow"))
from ascin_flow import compact_handoff, encode


def measure_handoff(context, history, evidence, *, occurrence, inspect, read_source):
    """Compact, retrieve and consume one handoff, returning local measurements.

    inspect receives the exact occurrence and complete retained overflow. In a
    dispatch fixture it should persist/dispatch the assignment and inspect via
    the receiving assignment's normal authority. It must return that overflow.
    read_source receives the recovered exact source reference and action.
    """
    started = perf_counter_ns()
    original = copy.deepcopy(context)
    overflow = compact_handoff(context, history, evidence, occurrence=occurrence)
    compacted = perf_counter_ns()
    reads = 0
    recovered = context
    if overflow is not None:
        recovered = inspect(context["handoff_overflow"], overflow)
        reads += 1
    # JSON round trips model saved receipt bytes and detect accidental omissions.
    recovered = json.loads(encode(recovered))
    if overflow is not None and recovered != original:
        raise AssertionError("stored overflow changed the complete handoff")
    for key in ("action", "pinned_candidate", "required_receipts", "recipe"):
        if recovered[key] != original[key]:
            raise AssertionError(f"handoff changed exact {key}")
    if recovered["instruction"] != original["instruction"]:
        raise AssertionError("handoff lost requested instruction")
    read_source(recovered["pinned_candidate"], recovered["action"])
    source_read = perf_counter_ns()
    # This is a deterministic consumer assertion, not an inference correctness or
    # speed claim. The receiving role's actual decision remains an installed check.
    if recovered["recipe"]["receipts"] != recovered["required_receipts"]:
        raise AssertionError("recipe does not bind the required receipts")
    complete = perf_counter_ns()
    return {
        "occurrence": occurrence,
        "inline_bytes": len(encode(context).encode("utf-8")),
        "full_bytes": len(encode(original).encode("utf-8")),
        "overflow_reads": reads,
        "local_compaction_ns": compacted - started,
        "local_first_source_read_ns": source_read - started,
        "local_verified_handoff_ns": complete - started,
        "inference_first_source_read_ns": None,
        "inference_first_correct_handoff_ns": None,
        "input_tokens": None,
        "cached_tokens": None,
    }


class TestOversizedRouteHandoffs(unittest.TestCase):
    def test_multiple_tester_returns_preserve_exact_action_and_recipe(self):
        retained, source_reads, metrics = {}, [], []
        candidate = {"commit": "a" * 40, "patch": "case-original-patch"}
        receipts = ["original-regression", "supplemental-regression", "mediator-plan"]
        history, summaries = [], {}
        roles = ("Tester", "Mediator", "Tester", "Coder", "Reviewer", "Mediator", "Tester", "Reviewer", "Test Acceptor")
        for index, role in enumerate(roles):
            receipt = f"report-{index}"
            history.append({"stage": role, "report_id": receipt})
            summaries[role] = {"receipt": receipt, "detail": "blocking finding: café " * 1800}
            required = receipts + [entry["report_id"] for entry in history]
            action = {"role": role, "work": "Run the exact saved recipes and retain independent checks.",
                      "resume": "Reviewer", "step": index}
            context = {
                "issue": "oversized-route-case", "stage": role,
                "instruction": "Read the full blocking finding before deciding; preserve all open assertions.",
                "action": action, "pinned_candidate": candidate,
                "required_receipts": required,
                "recipe": {"artifact": "original-regression", "supplement": "supplemental-regression",
                           "receipts": required, "assertions": ["custody", "same-patch", "installed-open"]},
                "history": copy.deepcopy(summaries),
                "case_addenda": [{"receipt": "mediator-plan", "decision": "Full acceptance background. " * 2500}],
                "evidence": [],
            }
            evidence = {ref: {"id": ref, "tool": "case.report.v1"} for ref in required}
            occurrence = f"oversized-route-{index}"

            def inspect(ident, overflow):
                self.assertEqual(ident, occurrence)
                # Persisted byte representation survives a fresh reader; scratch
                # storage is never needed for the complete handoff.
                retained[ident] = encode(overflow)
                return json.loads(retained[ident])

            def read_source(pin, requested_action):
                self.assertEqual(pin, candidate)
                self.assertEqual(requested_action, action)
                source_reads.append((occurrence, copy.deepcopy(pin)))

            metrics.append(measure_handoff(context, history, evidence, occurrence=occurrence,
                                           inspect=inspect, read_source=read_source))
            self.assertEqual(context["action"], action)
            self.assertEqual(context["required_receipts"], required)
            self.assertEqual(context["pinned_candidate"], candidate)
            self.assertIn("receipt.inspect.v1", context["instruction"])
            self.assertLessEqual(metrics[-1]["inline_bytes"], 16000)
            self.assertGreater(metrics[-1]["full_bytes"], 16000)
            self.assertEqual(metrics[-1]["overflow_reads"], 1)
        self.assertEqual(len(source_reads), len(roles))
        self.assertEqual(len(retained), len(roles))
        print("P3-08.8_LOCAL_MEASUREMENTS=" + encode(metrics))


if __name__ == "__main__":
    unittest.main(verbosity=2)
