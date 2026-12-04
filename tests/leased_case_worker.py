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

PEER_ACTIONS = ("peer-start", "peer-observe", "peer-enroll", "peer-reset")
PEER_PROGRAM = '''import json

context = json.loads(input())
target = context["binding"]["target"]

def invoke(step, operation, **inputs):
    print(json.dumps({"id":step,"operation":operation,**inputs}),flush=True)
    return json.loads(input())

def peer(step, action, label, **arguments):
    return invoke(step,"fixture",action=action,arguments={"peer":label,**arguments})

first = peer("open-first","peer-start","first")["proof"]
second = peer("open-second","peer-start","second")["proof"]
for result in (first,second):
    assert result["commit"] == target["commit"] and result["artifact_sha256"] == target["artifact_sha256"]
    assert result["runtime"]["hub"] == result["hub"] and result["runtime"]["source"] == result["commit"]
assert len({first["slot"],second["slot"],target["fresh_target"]}) == 3
assert first["instance"] != second["instance"] and first["hub"] != second["hub"]
left = peer("read-first","peer-observe","first",absent="second")
right = peer("read-second","peer-observe","second",absent="first")
assert left["proof"] == first and left["absent"] == second["issue"]
assert right["proof"] == second and right["absent"] == first["issue"]
assert peer("queue-third","peer-start","queued")["queued"] is True
restart = invoke("restart-flow","restart")
assert restart["before"] != restart["after"]
assert peer("retry-first","peer-start","first")["proof"] == first
assert left["signer"] is None and right["signer"] is None
registry = peer("enroll-first","peer-enroll","first")
assert registry["proof"] == first and registry["registry"]["grants"]
assert registry["registry"]["hub"] == first["hub"] and registry["registry"]["signer_sha256"]
reset = peer("reset-first","peer-reset","first")["reset"]
assert reset["released"] and reset["baseline"] == "empty" and reset["instance"] == first["instance"]
assert peer("peer-still-serving","peer-observe","second")["proof"] == second
third = peer("admit-third","peer-start","queued")["proof"]
assert third["instance"] not in (first["instance"],second["instance"])
assert peer("read-new-slot","peer-observe","queued",absent="first")["absent"] == first["issue"]
assert peer("reset-second","peer-reset","second")["reset"]["released"]
assert peer("reset-third","peer-reset","queued")["reset"]["released"]
proofs = [
    ["open-first","open-second"], ["read-first","read-second"],
    ["queue-third"], ["restart-flow","retry-first"], ["read-first","read-second","enroll-first"],
    ["reset-first","peer-still-serving","admit-third","read-new-slot","reset-second","reset-third"],
]
print(json.dumps({"assertions":[{"id":criterion,"passed":True,"evidence":links}
                              for criterion,links in zip(context["assertions"],proofs)]}),flush=True)
'''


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
        declared = [{"operation":"fixture","action":name} for name in PEER_ACTIONS]
        declared.append({"operation":"restart"})
        prior = yield "receipt_inspect_v1", {"invocation":context["prior"]["id"]}
        recipe = {"schema":"ascin.installed-check-recipe.v1",
                  "steps":[{"id":"serving","operation":"hub.field.v1","field":"draining","equals":False}],
                  "programs":[issue], "program_requirements":{issue:declared}}
        written = yield export(json.dumps(recipe))
        yield report("passed", "Carry the six lifecycle assertions to combined acceptance. "
                     "Use the private rehearsal's real sibling lease operations.", [prior,written])
    elif stage == "accept_combined":
        prior = yield "receipt_inspect_v1", {"invocation":context["prior"]["id"]}
        batch = context["batch_evidence"]
        issue = batch["members"][0]["issue"]
        if result := (batch.get("program_results") or {}).get(issue):
            executed = yield "receipt_inspect_v1", {"invocation":result["id"]}
            if result["state"] != "succeeded":
                yield report("failed", "The scripted peer lifecycle failed. Inspect the retained receiver result.",
                             [prior,executed])
                return
            observations = executed["result"]["result"]
            assert observations["passed"] and [step["id"] for step in
                                               observations["batch_acceptance"]["steps"]] == ASSERTIONS
            receipts = [prior,executed]
            for member in prior["result"]["result"]["member_results"].values():
                for ident in dict.fromkeys([member["regression"], *(
                        entry["rerun"] for entry in member.get("source_regressions", []))]):
                    receipts.append((yield "receipt_inspect_v1", {"invocation":ident}))
            yield report("passed", "Observed real sibling leases, queueing, retry, scoped enrollment and reset.",receipts)
            return
        assert issue in batch["programs"] and batch["programs"][issue]["program"] is None
        written = yield export(PEER_PROGRAM)
        yield report("blocked", {"test_member":issue,"recipe":written["result"]}, [prior,written])
    elif stage == "Batcher":
        assert context["accepted_member"]["disposable_acceptance"] and not context.get("open_batches")
        yield report("passed", {"batch":None, "reason":"Place the accepted case in a new isolated rehearsal draft."})
    else:
        yield report("blocked", f"The isolated rehearsal requires investigation at {stage}.")
