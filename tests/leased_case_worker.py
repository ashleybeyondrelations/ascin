"""Scripted role decisions for the individual leased-VM case rehearsal."""
import hashlib
import json


ASSERTIONS = [
    "reserve-exact-candidates", "observe-concurrent-isolation", "queue-third-case",
    "replay-same-reservation", "enroll-from-reviewed-plan", "verify-reset-before-reuse",
]
VERIFY_FLOW_REQUEST = "Open a scope decision to prove this installed Flow can route a fresh case."
REQUEST = (
    "Assign an isolated disposable to each reviewed case, including same-schema changes. "
    "Retain the serving Core and Flow identity and case evidence through individual Test "
    "Acceptor. Two cases must serve independently while the third waits. Preserve a "
    "reservation across restart and retry. Enroll utilities only when the plan requires "
    "them, including a late request. Verify stop and cleanup before reusing a slot and "
    "retain evidence while its peer stays up. Carry the combined installed checks forward."
)
PLAN = {
    "criterion": REQUEST,
    "reason": "Concurrent guests and verified reset require the combined installed receiver. "
              "The individual target can establish which reviewed Core and Flow are serving.",
    "assertions": ASSERTIONS,
}


def report(outcome, detail, evidence=()):
    if isinstance(detail, dict):
        detail = json.dumps(detail)
    return "case_report_v1", {"outcome":outcome, "detail":detail,
                              "evidence":[r["id"] for r in evidence]}


def export(content):
    return "artifact_put_v1", {"content":content, "sha256":hashlib.sha256(content.encode()).hexdigest()}


def perform(context, inputs):
    stage = context["stage"]
    if stage == "Scoper" and context.get("request") == VERIFY_FLOW_REQUEST:
        yield report("clarification", "Confirm the scope of this installed-runtime probe.")
    elif stage == "Scoper":
        source = yield "source_read_v1", {"path":"flow/fresh_disposable.py"}
        yield report("passed", "Acceptance requires " + ", ".join(ASSERTIONS), [source])
    elif stage == "Tester":
        if context.get("batch_acceptance"):
            assert context["batch_acceptance"]["plan"] == PLAN
            assert context["installed_baseline"]["regression"]
            yield report("passed", "Retain the original baseline and the six combined obligations.")
        else:
            source_test = yield export((inputs/"regression.py").read_text())
            check = yield "case_check_v1", {"regression":source_test["result"]}
            assert check["result"]["passed"] is False, check
            yield report("mediate", "The independently executed baseline failed the verified reset. "
                         "The combined installed service must prove the six lifecycle criteria.", [source_test, check])
    elif stage == "Deployer" and (recovery := context.get("deployment_recovery")):
        inspected = []
        for key in ("receipt","release_check","deployment"):
            if call := recovery.get(key):
                inspected.append((yield "receipt_inspect_v1", {"invocation":call}))
        if recovery.get("release_check"):
            detail = "The registered release check failed. Inspect the retained release-check receipt."
        else:
            detail = "Deployment or installed verification failed. Inspect the target-state and receiver diagnostics."
        yield report("failed", detail, inspected)
    elif stage == "Mediator" and context.get("batch_acceptance"):
        yield report("blocked", "The release is still blocked after failed deployment. "
                     "The six installed checks remain assigned to Batch Test Acceptor.")
    elif stage == "Mediator" and not context.get("unexpected_halt"):
        yield report("passed", {"batch_acceptance":PLAN})
    elif stage == "Coder":
        patch = yield export((inputs/"repair.patch").read_text())
        check = yield "case_check_v1", {"regression":context["installed_baseline"]["regression"], "patch":patch["result"]}
        assert check["result"]["passed"] is True, check
        yield report("passed", "The reviewed reset correction passes the original regression.", [patch,check])
    elif stage == "Reviewer":
        regression = context["installed_baseline"]["regression"]
        patch = context["candidate_patch"]
        saved = context["installed_tester"]["batch_acceptance"]
        assert saved["plan"] == PLAN
        evidence = []
        for reference in (regression, patch):
            read = yield "artifact_read_v1", reference
            assert read["result"]["reference"] == reference
            assert hashlib.sha256(read["result"]["content"].encode()).hexdigest() == reference["sha256"]
            evidence.append(read)
        plan = yield "receipt_inspect_v1", {"invocation":saved["mediator"]["report"]}
        check = yield "case_check_v1", {"regression":regression, "patch":patch}
        assert check["result"]["passed"] and check["result"]["patch"] == patch
        yield report("passed", {"batch_plan":saved["mediator"]["report"], "patch":patch, "check":check["id"],
                                "reason":"Approved the exact reset patch and retained combined obligations."},
                     [*evidence, plan, check])
    elif stage == "Acceptor":
        installed = context["installed_verification"]
        verified = installed["result"]
        reference = verified["probe_result"]
        read = yield "artifact_read_v1", reference
        content = read["result"]["content"]
        assert hashlib.sha256(content.encode()).hexdigest() == reference["sha256"]
        proof = json.loads(content)
        assert proof["passed"] and proof["deployment"] == installed["deployment"]
        assert proof["verification"] == installed["verification"] and proof["observations"]
        assert proof["installed_checks"]["batch_acceptance"]["plan"] == PLAN
        assert verified["fresh_target"] and verified["flow_runtime"]
        for field in ("fresh_target","commit","artifact_sha256","generation","target_hub","flow_runtime","disposable_vm"):
            assert proof[field] == verified[field] == installed["deployed"][field], field
        evidence = [read]
        for receipt in (context.get("reviewed_build_receipt"), (context.get("reviewed_release_suite") or {}).get("check")):
            if receipt:
                evidence.append((yield "receipt_inspect_v1", {"invocation":receipt}))
        yield report("passed", "Inspected the exact serving VM. All six combined assertions remain due.", evidence)
    elif stage == "plan_checks":
        members = context["batch_evidence"]["members"]
        assert len(members) == 1 and members[0]["batch_acceptance"]["plan"] == PLAN
        issue = members[0]["issue"]
        # The plan deliberately left the program for Batch Test Acceptor. Use the
        # supported late-authored path, including the scoped evidence inbox.
        declared = [{"operation":"fixture","action":"start-flow"},
                    {"operation":"fixture","action":"flow-stage","stage":"Acceptor"},
                    {"operation":"request","identity":"acceptance","method":"GET","route":"acceptance-inbox-latest"},
                    {"operation":"restart"}]
        prior = yield "receipt_inspect_v1", {"invocation":context["prior"]["id"]}
        recipe = {"schema":"ascin.installed-check-recipe.v1",
                  "steps":[{"id":"serving","operation":"hub.field.v1","field":"draining","equals":False}],
                  "programs":[issue], "program_requirements":{issue:declared}}
        written = yield export(json.dumps(recipe))
        yield report("passed", "Carry the six lifecycle assertions to combined acceptance. "
                     "Request the enrolled nested Flow and evidence inbox operations.", [prior,written])
    elif stage == "accept_combined":
        prior = yield "receipt_inspect_v1", {"invocation":context["prior"]["id"]}
        batch = context["batch_evidence"]
        issue = batch["members"][0]["issue"]
        if result := (batch.get("program_results") or {}).get(issue):
            yield report("failed", "The installed test could not establish the independent peer "
                         "reservations required by this batch.", [prior])
            return
        assert issue in batch["programs"] and batch["programs"][issue]["program"] is None
        # Try the first decisive precondition through the real, approved broker.
        # All six assertions remain outstanding when the two peer starts resolve
        # to one fixture. Never translate a separate infrastructure run into a pass.
        program = """import json
import sys

context = json.loads(input())
def start(ident):
    print(json.dumps({"id":ident,"operation":"fixture","action":"start-flow",
                      "arguments":{"brief":"Exercise the isolated disposable reservation."}}),flush=True)
    return json.loads(input())["fields"]["issue"]

first, second = start("reserve-peer-a"), start("reserve-peer-b")
if first == second:
    raise RuntimeError("Two independent peer starts resolved to the same fixture: " + first)
raise RuntimeError("The enrolled fixture did not expose a receipt binding both distinct leases to the reviewed candidates")
"""
        written = yield export(program)
        yield report("blocked", {"test_member":issue,"recipe":written["result"]}, [prior,written])
    elif stage == "Batcher":
        assert context["accepted_member"]["disposable_acceptance"] and not context.get("open_batches")
        yield report("passed", {"batch":None, "reason":"Place the accepted case in a new isolated rehearsal draft."})
    else:
        yield report("blocked", f"The isolated rehearsal requires investigation at {stage}.")
