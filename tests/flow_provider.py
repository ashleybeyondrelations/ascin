#!/usr/bin/python3
"""Scripted provider for the disposable feature and restart rehearsal."""
import hashlib
from pathlib import Path
import json
import os
import secrets
import sys


def task(tool,req):
    return tool.replace(".","_"),req


def packet(text):
    return task("artifact.put.v1",{"content":text,"sha256":hashlib.sha256(text.encode()).hexdigest()})


def rust_patch(array_type):
    return ("--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n"
            "-pub const MIGRATIONS: [u32; 1] = [1];\n"
            f"+pub const MIGRATIONS: {array_type} = [1, 2];\n")


MEDIATOR_ADDENDUM = ("The current source grant covers the counter. Tester records the source baseline. "
                      "Test Acceptor verifies the installed result on disposable.")


def test_evidence(context, purpose):
    request = {**context["evidence_lookup"], "purpose": purpose}
    entries = []
    while True:
        page = yield task("case.record.read.v1", request)
        result = page["result"]
        entries.extend(result["entries"])
        if result["next"] is None:
            return entries
        request = {**request, "offset": result["next"]}


def read_view(reference):
    receipt = yield task("case.record.read.v1", reference)
    result = receipt["result"]
    assert result["section"] == reference["section"] and result["revision"] == reference["revision"], result
    content = result["content"]
    if isinstance(content, dict) and content.get("format") == "concatenate page text in order, then parse JSON":
        parts = []
        for number in range(content["pages"]):
            page = yield task("case.record.read.v1", {"section":content["page_section_prefix"] + str(number),
                                                     "revision":content["page_revision"]})
            parts.append(page["result"]["content"]["text"])
        raw = "".join(parts)
        assert hashlib.sha256(raw.encode()).hexdigest() == content["sha256"], reference
        content = json.loads(raw)
    return content


# This fixture is a provider, not Flow: read the admitted catalog through the
# worker's real registered tools. Only fetch stage inputs and history needed by
# the scripted decision. The legacy provider route below remains usable.
TASK_INPUTS = {
    "Scoper": ("owner_decision",),
    "Tester": ("case_addenda", "route_work", "routing_contract", "batch_acceptance", "installed_baseline"),
    "Coder": ("owner_decision", "route_work"),
    "Reviewer": ("case_addenda", "routing_contract"),
    "Repair": ("compile_diagnostic", "installed_baseline"),
    "Mediator": ("case_addenda", "mediation_route_error", "routing_contract", "batch_acceptance"),
    "Deployer": ("deployment_recovery",),
    "Migrator": ("disposable_migration",),
    "Acceptor": ("disposable_candidate", "owner_decision", "operation_history", "installed_verification",
                 "reviewed_build_receipt", "reviewed_release_suite"),
}
BATCH_INPUTS = {
    "implementer": ("prior",),
    "repair": ("prior", "source", "previous", "repair_contract"),
    "migration_mediation": ("prior", "source", "previous"),
    "plan_checks": ("prior",),
    "migrator": ("prior", "previous"),
    "review": ("prior", "source"),
    "test_deployer": ("prior",),
    "accept_combined": ("prior",),
}
BATCH_EVIDENCE = {
    "implementer": ("members",),
    "repair": ("compose", "migration_hold"),
    "migration_mediation": ("compose", "migration_hold"),
    "plan_checks": ("compose",),
    "migrator": ("compose",),
    "review": ("compose", "migration", "repairs"),
    "test_deployer": ("compose",),
    "accept_combined": ("compose",),
}


def read_minimal_context(context, lease_case):
    admitted = context["context"]
    catalog = yield from read_view(admitted)
    current = yield from read_view(catalog["task"])
    stage = context["stage"]
    assert current["stage"] == stage, current
    if stage in BATCH_INPUTS:
        # Exercise the same selective reads available to a real batch worker.
        # The fixture never receives the admission-only individual_context.
        for key in BATCH_INPUTS[stage]:
            if key in current["inputs"]:
                context[key] = yield from read_view(current["inputs"][key])
        evidence = yield from read_view(catalog["batch_evidence"])
        context["batch_evidence"] = {}
        wanted=list(BATCH_EVIDENCE[stage])
        if lease_case and stage in ("plan_checks", "accept_combined"):
            wanted.extend(("members", "programs", "program_results"))
        for key in dict.fromkeys(wanted):
            if key not in evidence:
                continue
            value = yield from read_view(evidence[key])
            if key == "members":
                members=[]
                for member in value:
                    members.append((yield from read_view(member["reference"])))
                value=members
            elif key in ("programs", "program_results"):
                entries={}
                for issue,reference in value.items():
                    entries[issue]=yield from read_view(reference)
                value=entries
            context["batch_evidence"][key]=value
        return
    scope = yield from read_view(catalog["approved_scope"])
    context["request"] = scope["request"]
    context["evidence_lookup"] = catalog["evidence"]
    for key in TASK_INPUTS.get(stage, ()):
        if key in current["inputs"]:
            context[key] = yield from read_view(current["inputs"][key])
    if lease_case:
        if stage in ("Coder", "Reviewer"):
            context["installed_baseline"] = {"regression": (yield from selected_test_reference(context, "active_regression"))}
        if stage == "Reviewer":
            context["candidate_patch"] = yield from selected_test_reference(context, "candidate_patch")
            plan = yield from read_view(catalog["plan"])
            context["installed_tester"] = {"batch_acceptance":plan["batch_acceptance"]}
        return
    if stage in ("Scoper", "Mediator", "Reviewer", "Acceptor"):
        roles = {"Scoper":{"Mediator"}, "Mediator":{"Acceptor"}, "Reviewer":{"Mediator","Reviewer"},
                 "Acceptor":{"Acceptor"}}[stage]
        if stage == "Mediator" and context["request"].startswith("Rehearse queued routing"):
            roles = {"Reviewer"}
        context["history"] = context.pop("operation_history", {})
        for entry in (yield from test_evidence(context, "findings")):
            role = entry["provenance"]["role"].split(".")[0].capitalize()
            if role in roles:
                context["history"][role] = {"receipt":entry["reference"]["invocation"]}
        if stage == "Mediator" and "Acceptor" in context["history"]:
            prior = yield task("receipt.inspect.v1", {"invocation":context["history"]["Acceptor"]["receipt"]})
            context["history"]["Acceptor"]["outcome"] = prior["result"]["result"]["outcome"]
    if stage == "Reviewer" and not context["request"].startswith("Rehearse queued routing"):
        decision = yield from read_view(catalog["decision"])
        history = yield from read_view(decision["history"])
        context["case_owner_decisions"] = []
        for entry in reversed(history):
            rationale = yield from read_view(entry["rationale"])
            context["case_owner_decisions"].append({"parent":entry["parent"],
                                                  "decision":rationale["case_continuation"]})


def selected_test_reference(context, purpose):
    entries = yield from test_evidence(context, purpose)
    if (not entries and purpose == "active_regression"
            and context.get("request", "").startswith("Rehearse queued routing")):
        # A routed Tester can retain the original check without publishing a new
        # baseline selection. Recover the fixture's one regression from its
        # admitted source ledger, including checks before the queued route.
        entries = yield from test_evidence(context, "source_regression")
        references = {json.dumps(entry["reference"], sort_keys=True) for entry in entries}
        assert len(references) == 1, entries
        return json.loads(references.pop())
    [entry] = entries
    return entry["reference"]


def perform_queued_route(context, report):
    inline = context
    if "handoff_overflow" in context:
        inspected = yield task("receipt.inspect.v1", {"invocation": context["handoff_overflow"]})
        overflow = inspected["result"]["handoff_overflow"]
        context = overflow["content"]
    stage = context["stage"]
    if stage == "Scoper":
        yield report("passed", "Change the fixture count to two. " + "Scope. " * 1000)
        return
    if stage == "Tester" and "route_work" not in context:
        artifact = yield packet("import runpy\nassert runpy.run_path('counter.py')['count']() == 2\n")
        baseline = yield task("case.check.v1", {"regression": artifact["result"]})
        assert baseline["result"]["passed"] is False, baseline
        yield report("passed", "Recorded the failing baseline. " + "Baseline. " * 700, [artifact, baseline])
        return
    if stage == "Mediator":
        contract = context["routing_contract"]
        first = context["history"]["Reviewer"]["receipt"]
        correction = {"stage": "Tester", "work": "Reuse the pinned regression.",
                      "reason": "Confirm the original check.", "evidence": [first]}
        followup = {**correction, "stage": "Coder", "work": "Prepare the reviewed fix."}
        plan = {"revision": contract["revision"], "steps": [correction, followup], "resume_stage": None}
        denied = yield task("case.route.v1", {**plan, "revision": 999})
        assert denied["state"] == "failed" and "revision:" in denied["detail"], denied
        changes = yield task("case.route.v1", {**plan, "steps": [{**correction, "evidence": ["another-case"]}]})
        assert changes["state"] == "failed" and "evidence:" in changes["detail"], changes
        if context["request"].endswith("owner approval."):
            plan["revised_criteria"] = ["The fixture counter returns two after relaunch."]
        proposal = yield task("case.route.v1", plan)
        assert proposal["result"]["proposal"] == plan, proposal
        yield report("passed", "Use the registered correction. " + "Finding. " * 750)
        return
    if stage == "Tester":
        work = context["route_work"]
        contract = context["routing_contract"]
        evidence = yield task("receipt.inspect.v1", {"invocation": work["evidence"][0]})
        assert evidence["result"]["id"] == work["evidence"][0], evidence
        [pending] = contract["pending"]
        amended = {**pending, "work": "Apply the correction from the reviewed baseline."}
        proposal = yield task("case.route.v1", {"revision": contract["revision"], "steps": [amended], "resume_stage": None})
        assert proposal["state"] == "succeeded", proposal
        assert inline.get("context") or inline.get("handoff_overflow"), "case did not exercise on-demand context"
        yield report("passed", "Original evidence retained.", [evidence])
        return
    if stage == "Coder":
        if "route_work" in context:
            assert context["route_work"]["work"] == "Apply the correction from the reviewed baseline."
        patch = yield packet("--- a/counter.py\n+++ b/counter.py\n@@ -1,2 +1,2 @@\n def count():\n-    return 1\n+    return 2\n")
        if "evidence_lookup" in context:
            ref = yield from selected_test_reference(context, "active_regression")
        else:
            ref = next(e["result"]["regression"] for e in context["evidence"]
                       if e["tool"] == "case.check.v1" and e["result"]["patch"] is None)
        check = yield task("case.check.v1", {"regression": ref, "patch": patch["result"]})
        assert check["result"]["passed"], check
        yield report("passed", "Preserved the pinned baseline and produced a passing patch.", [patch, check])
        return
    assert stage == "Reviewer", context
    if "Mediator" not in context["history"]:
        yield report("mediate", "Coordinate the source handoff on the same case.")
        return
    assert "routing_contract" not in context, context
    if "evidence_lookup" in context:
        regression = yield from selected_test_reference(context, "active_regression")
        patch = yield from selected_test_reference(context, "candidate_patch")
        results = yield from test_evidence(context, "candidate_result")
        assert any(result["regression"] == regression and result["patch"] == patch
                   and result["status"] == "passed" for result in results), results
    else:
        coder = yield task("receipt.inspect.v1", {"invocation": context["history"]["Coder"]["receipt"]})
        refs = set(coder["result"]["result"]["evidence"])
        bound = next(e["result"] for e in context["evidence"]
                     if e["id"] in refs and e["tool"] == "case.check.v1")
        regression, patch = bound["regression"], bound["patch"]
    check = yield task("case.check.v1", {"regression": regression, "patch": patch})
    assert check["result"]["passed"], check
    yield report("passed", "Independent check passed after normal routing resumed.", [check])


def perform(context):
    if context.get("handoff_overflow") and not context.get("request", "").startswith("Rehearse queued routing"):
        retained = yield task("receipt.inspect.v1", {"invocation":context["handoff_overflow"]})
        context = retained["result"]["handoff_overflow"]["content"]
    stage=context["stage"]
    if os.environ.get("ASCIN_TEST_CASE_RECORDS") == "1" and stage in ("Scoper", "Reviewer"):
        manifest = yield task("case.record.read.v1", {"section":"reviewed/manifest"})
        assert manifest["result"]["content"]["schema"] == "ascin.case-manifest.v1", manifest
        revision = manifest["result"]["revision"]
        catalog = yield task("case.record.read.v1", {"section":"reviewed/manifest", "revision":revision, "limit":1})
        assert catalog["result"]["revision"] == revision, catalog
        if stage == "Scoper":
            update = yield task("case.record.update.v1", {"section":"draft/scoper.flow.v1/transport", "expected_revision":0,
                "content":{"text":"Exact scope retained through public provider tools."}})
            assert update["result"].get("revision") == 1 or update["result"].get("conflict") is True, update
        scope = yield task("case.record.read.v1", {"section":"draft/scoper.flow.v1/transport", "revision":1})
        assert scope["result"]["content"]["text"] == "Exact scope retained through public provider tools.", scope
    evidence=context.get("evidence",[])
    def report(outcome,detail,receipts=()):
        return task("case.report.v1",{"outcome":outcome,"detail":detail,"evidence":[r["id"] for r in receipts]})
    if os.environ.get("ASCIN_TEST_COMPOSITION_REPAIR") == "1" and stage in ("repair", "migration_mediation"):
        if context.get("handoff_overflow"):
            overflow = yield task("receipt.inspect.v1", {"invocation":context["handoff_overflow"]})
            context = overflow["result"]["handoff_overflow"]["content"]
        prior = yield task("receipt.inspect.v1", {"invocation":context["prior"]["id"]})
        citations = [prior]
        batch = context["batch_evidence"]
        hold = batch.get("migration_hold", {})
        if stage == "migration_mediation":
            if hold.get("report"):
                inspected = yield task("receipt.inspect.v1", {"invocation":hold["report"]})
                citations.append(inspected)
                assert inspected["result"]["result"]["outcome"] == "blocked", inspected
            else:
                assert prior["result"]["state"] == "failed", prior
                assert "source read temporarily unavailable" in prior["result"]["detail"], prior
            yield report("passed", "Retry only the exact pinned composition or checkpoint section read; preserve independent review.", citations)
            return
        conflict = prior["result"]["result"]
        assert conflict["kind"] == "conflict" and "commit" not in conflict, conflict
        assert context["repair_contract"]["checkpoint"] == conflict["checkpoint"], context
        assert context["repair_contract"]["schema"] == "ascin.composition-repair.v1", context
        assert all(info["size"] > 128 * 1024 for info in conflict["files"].values())
        if not hold:
            # Reproduce the real stale-purpose denied generation read without treating
            # succeeded checkpoint retention as completed composition.
            denied = yield task("receipt.inspect.v1", {"invocation":context["previous"]["deployment"]})
            assert denied["state"] == "failed" and "outside job authority" in denied["detail"], denied
            inspected_denial = yield task("receipt.inspect.v1", {"invocation":denied["id"]})
            assert inspected_denial["result"]["state"] == "failed", inspected_denial
            yield report("blocked", "The generation receipt read was denied; use the supplied checkpoint-scoped section authority.", [*citations,inspected_denial])
            return
        resolution = {"checkpoint":conflict["checkpoint"],"blobs":{},"edits":{}}
        for path, info in conflict["files"].items():
            [bounds] = info["sections"]
            section = yield task("source.read.v1", {"path":path,"blob":info["blob"],"offset":bounds["start"],"length":32768})
            tail_offset = max(bounds["start"], bounds["end"] - 32768)
            tail = yield task("source.read.v1", {"path":path,"blob":info["blob"],"offset":tail_offset,"length":32768})
            assert section["result"]["checkpoint"] == conflict["checkpoint"], section
            head = section["result"]["content"]
            prefix = "<<<<<<< combined-so-far\n    return 4\n"
            assert head.startswith(prefix), head[:200]
            tail_text = tail["result"]["content"]
            assert "    return 2\n>>>>>>> incoming-member" in tail_text, tail_text[-200:]
            divider = tail_offset + tail_text.index("||||||| member-base\n")
            citations.extend((section,tail))
            resolution["blobs"][path] = info["blob"]
            resolution["edits"][path] = [
                {"start":bounds["start"],"end":bounds["start"]+len(prefix),"text":"    return 2\n"},
                {"start":divider,"end":bounds["end"],"text":""}]
        artifact = yield packet(json.dumps(resolution))
        yield report("passed", "Reconciled the exact checkpoint with a compact bound resolution artifact.", [*citations,artifact])
        return
    if context.get("request", "").startswith("Rehearse queued routing"):
        yield from perform_queued_route(context, report)
        return
    lost_start = context.get("request") == "Exercise a lost turn-start reply."
    scripted_halt = lost_start or context.get("request") == "Exercise a provider halt after saving evidence."
    halt = context.get("unexpected_halt", {})
    if stage == "Mediator" and halt.get("kind") == "provider":
        failed = yield task("receipt.inspect.v1", {"invocation":halt["receipt"]})
        assert failed["result"]["state"] == "failed", failed
        inspected = [failed]
        if scripted_halt:
            assert halt["stage"] == "Tester", halt
            if not lost_start:
                baseline = next(ref for ref in evidence if ref["tool"] == "case.check.v1")
                check = yield task("receipt.inspect.v1", {"invocation":baseline["id"]})
                assert check["result"]["result"]["passed"] is False, check
                inspected.append(check)
            denied = yield task("source.read.v1", {"path":"counter.py"})
            assert denied["state"] == "failed" and "report-only halt" in denied["detail"], denied
        yield report("blocked", "Record a disposition pending provider review.", inspected)
        return
    if scripted_halt:
        if stage == "Scoper":
            yield report("passed", "Check the disposable counter.")
        elif stage == "Tester":
            test = yield packet("assert False, 'fixture baseline'")
            check = yield task("case.check.v1", {"regression":test["result"]})
            assert check["result"]["passed"] is False
            # The provider exits the turn before the role can file its report.
        else:
            raise AssertionError("a report-only halt dispatched work")
        return
    if stage=="Scoper":
        if "Mediator" not in context["history"]:
            yield report("blocked","Can an authorized stage run the installed check?")
        elif "owner_decision" not in context:
            read=yield task("source.read.v1",{"path":"counter.py"})
            yield report("clarification","Specify the expected displayed count.",[read])
        else:
            read=yield task("source.read.v1",{"path":"counter.py"})
            yield report("passed","The deployed counter must return two.",[read])
    elif stage=="Mediator":
        if busy_mediator and not context.get("mediation_route_error"):
            yield report("passed",json.dumps({"next_stage":"Tester"}))
            return
        decision = ("Use the settled disposable observation for installed acceptance."
                    if context["history"].get("Acceptor", {}).get("outcome") == "blocked"
                    else MEDIATOR_ADDENDUM)
        yield report("passed",decision)
    elif stage=="Tester":
        assert [a["decision"] for a in context["case_addenda"]] == [MEDIATOR_ADDENDUM]
        test=yield packet("from pathlib import Path\nimport runpy\nassert runpy.run_path(str(Path.cwd()/'counter.py'))['count']() == 2\n")
        baseline=yield task("case.check.v1",{"regression":test["result"]})
        assert not baseline["result"]["passed"],baseline
        yield report("passed","The serving baseline fails the initial regression.",[test,baseline])
    elif stage=="Coder":
        revised=context.get("owner_decision")=="Continue after two failed reviews."
        diff = "--- a/counter.py\n+++ b/counter.py\n@@ -1,2 +1,2 @@\n def count():\n-    return 1\n+    return "+("2" if revised else "3")+"\n"
        if revised:
            diff += rust_patch("[u32; 1]")
        patch = yield packet(diff)
        if "evidence_lookup" in context:
            regression = yield from selected_test_reference(context, "active_regression")
        else:
            regression = next(r["result"] for r in evidence if r["tool"] == "artifact.put.v1")
        checked=yield task("case.check.v1",{"regression":regression,"patch":patch["result"]})
        yield report("passed","Proposed a patch against the original base.",[patch,checked])
    elif stage=="Reviewer":
        assert [a["decision"] for a in context["case_addenda"]] == [MEDIATOR_ADDENDUM]
        decisions=[entry["decision"] for entry in context["case_owner_decisions"]]
        assert decisions[0]=="The expected count is two."
        if "evidence_lookup" in context:
            regression = yield from selected_test_reference(context, "active_regression")
            patch = yield from selected_test_reference(context, "candidate_patch")
        else:
            artifacts = [r["result"] for r in evidence if r["tool"] == "artifact.put.v1"]
            regression, patch = artifacts[0], artifacts[-1]
        checked = yield task("case.check.v1", {"regression":regression, "patch":patch})
        if checked["result"]["passed"]:
            yield report("passed","Independent regression checked.",[checked])
        else:
            if "evidence_lookup" in context:
                results = yield from test_evidence(context, "source_check")
                previous_review = any(result["provenance"]["role"] == "reviewer.flow.v1"
                                      and result["status"] == "failed" for result in results)
            else:
                previous_review = "Reviewer" in context["history"]
            finding = "The reviewed count still differs." if previous_review else "Incorrect count."
            detail = {"blocker":{"operation":"case.check.v1","prerequisite":"expected-count",
                                 "recovery":"correct-count"},"finding":finding}
            yield report("failed",json.dumps(detail),[checked])
    elif stage=="Repair":
        assert "E0308" in context["compile_diagnostic"], context
        if "context" in context:
            if "installed_baseline" in context:
                regression = context["installed_baseline"]["regression"]
            else:
                entries = yield from test_evidence(context, "source_regression")
                references = {json.dumps(entry["reference"], sort_keys=True) for entry in entries}
                assert len(references) == 1, entries
                regression = json.loads(references.pop())
        else:
            regression=next(r["result"] for r in evidence if r["tool"]=="artifact.put.v1")
        patch=yield packet("--- a/counter.py\n+++ b/counter.py\n@@ -1,2 +1,2 @@\n def count():\n-    return 1\n+    return 2\n" + rust_patch("[u32; 2]"))
        checked=yield task("case.check.v1",{"regression":regression,"patch":patch["result"]})
        assert checked["result"]["passed"], checked
        yield report("passed","Corrected the migration array length.",[patch,checked])
    elif stage=="Implementer":
        assert [entry["decision"] for entry in context["case_owner_decisions"]]==[
            "The expected count is two.","Continue after two failed reviews."]
        review = yield task("receipt.inspect.v1", {"invocation":context["history"]["Reviewer"]["receipt"]})
        approved = review["result"]["result"]
        assert approved["outcome"] == "passed", review
        [check] = [entry["id"] for entry in evidence
                   if entry["tool"] == "case.check.v1" and entry["id"] in approved["evidence"]]
        published = yield task("case.publish.v1", {"check":check, "preflight":context["compile_receipt"]})
        yield report("passed","Integrated the exact reviewed source.",[published])
    elif stage in ("implementer","plan_checks","migrator","review","test_deployer","accept_combined"):
        reference=yield task("receipt.inspect.v1",{"invocation":context["prior"]["id"]})
        assert reference["result"]["id"]==context["prior"]["id"]
        receipts=[reference]
        detail="Compose the exact reviewed changes on canonical main."
        batch=context.get("batch_evidence")
        if batch:
            inspect=[]
            if stage=="implementer":
                for member in batch["members"]:
                    inspect.extend((member["publication"],member["acceptance"]))
            elif stage=="plan_checks":
                receipts.append((yield packet(json.dumps({"schema":"ascin.installed-check-recipe.v1","steps":[
                    {"id":"serving","operation":"hub.field.v1","field":"draining","equals":False}]}))))
            elif stage=="migrator":
                inspect.append(batch["compose"])
            elif stage=="review":
                inspect.extend((batch["compose"],batch["migration"]))
                if os.environ.get("ASCIN_TEST_COMPOSITION_REPAIR") == "1":
                    source = yield task("source.read.v1", {})
                    assert source["result"]["commit"] == context["source"], source
                    assert "counter.py" in source["result"]["files"], source
                    resolution = yield task("artifact.read.v1", batch["repairs"][0]["artifact"])
                    saved = json.loads(resolution["result"]["content"])
                    assert saved["checkpoint"] == batch["repairs"][0]["checkpoint"], saved
                    receipts.extend((source,resolution))
            elif stage=="accept_combined":
                for member in reference["result"]["result"]["member_results"].values():
                    inspect.append(member["regression"])
                    inspect.extend(entry["rerun"] for entry in member.get("source_regressions", []))
            for invocation in inspect:
                inspected=yield task("receipt.inspect.v1",{"invocation":invocation})
                assert inspected["result"]["id"]==invocation
                receipts.append(inspected)
        if stage=="test_deployer":
            assert reference["result"]["state"]=="failed"
            detail=json.dumps({"action":"retry","operation":context["prior"]["id"],"reason":"The installed API is available again."})
        if stage=="migrator":
            detail=json.dumps({"schema_version":context["previous"]["schema_version"],
                               "paths":{},"intent":"This is a same-schema fixture."})
        yield report("passed",detail,receipts)
    elif stage == "Deployer":
        blocked = yield task("receipt.inspect.v1", {"invocation": "manual-observe"})
        assert blocked["state"] == "failed" and "outside job authority" in blocked["detail"]
        recovery = context["deployment_recovery"]
        receipt = yield task("receipt.inspect.v1", {"invocation": recovery["receipt"]})
        failed = receipt["result"]
        assert failed["state"] == "failed" and failed["tool"] == recovery["tool"]
        evidence = failed["deployment_failure"]
        assert evidence["before"] == evidence["after"]
        citations = [receipt]
        if "deployment" in recovery:
            deployed = yield task("receipt.inspect.v1", {"invocation": recovery["deployment"]})
            assert deployed["result"]["state"] == "succeeded"
            assert deployed["result"]["tool"] == "maintenance.deploy.v1"
            assert evidence["phase"] == "observation"
            citations.append(deployed)
        else:
            assert evidence["phase"] == "preparation"
        yield report("passed", "The fixture is ready and the exact operation can be retried.", citations)
    elif stage=="Batcher":
        assert context["accepted_member"]["disposable_acceptance"]
        assert context["open_batches"]==[]
        yield report("passed",json.dumps({"batch":None,"reason":"Open the first isolated batch."}))
    elif stage=="AcceptProduction" and "production" in context:
        assert context["production"]["generation"]==2
        proof=yield task("receipt.inspect.v1",{"invocation":context["production"]["observation"]})
        assert proof["result"]["result"]["selected"]["artifact_sha256"]==context["production"]["artifact_sha256"]
        yield report("passed","Observed the exact accepted production selection.",[proof])
    elif stage in ("Acceptor","AcceptProduction"):
        if stage == "Acceptor" and "Acceptor" not in context["history"]:
            yield report("blocked", "Which settled evidence proves the installed result?")
            return
        if (stage == "Acceptor" and context.get("disposable_candidate")
                and "owner_decision" not in context):
            yield report("blocked", "The installed evidence still needs an owner decision.")
            return
        observed="Verify" if stage=="Acceptor" else "ObserveProduction"
        serving=json.loads(context["history"][observed]["detail"])
        publication = context.get("disposable_candidate")
        if publication is None:
            if "context" in context:
                entries = yield from test_evidence(context, "receipt")
                [ref] = [entry["reference"]["invocation"] for entry in entries if entry.get("tool") == "case.publish.v1"]
                published = yield task("receipt.inspect.v1", {"invocation":ref})
                publication = published["result"]["result"]
            else:
                publication = next(r["result"] for r in evidence if r["tool"]=="case.publish.v1")
        assert serving["commit"]==publication["commit"] and serving["count"]==2
        yield report("passed","Observed count 2 on the published revision.")


def assignment_program(context, lease_case):
    if "context" in context and "task" in context:
        yield from read_minimal_context(context, lease_case)
    if busy_mediator and context["stage"] == "Mediator" and not context.get("case_addenda"):
        busy = Path("../busy-threads")
        busy.mkdir(exist_ok=True)
        (busy/thread_id).touch()
    if lease_case and context["stage"] not in ("implementer","migrator","review","test_deployer"):
        from leased_case_worker import perform as perform_leased_case
        yield from perform_leased_case(context, Path(lease_case))
    else:
        yield from perform(context)


def emit(**v):
    print(json.dumps(v),flush=True)


configured_project = os.environ.get("ASCIN_CODEX_PROJECT_ID", "").strip()
headless = os.environ.get("ASCIN_CODEX_HEADLESS_WORKERS") == "1"
busy_mediator = os.environ.get("ASCIN_SCRIPTED_BUSY_MEDIATOR") == "1"
locked_continuation = os.environ.get("ASCIN_SCRIPTED_LOCKED_CONTINUATION") == "1"
disconnect_worker = os.environ.get("ASCIN_SCRIPTED_DISCONNECT") == "1"
rollouts = Path("../fake-provider-turns")
rollouts.mkdir(exist_ok=True)
for line in sys.stdin:
    msg=json.loads(line)
    method=msg.get("method")
    if method=="initialize":
        emit(id=msg["id"],result={})
    elif method=="project/create":
        assert not configured_project, "an existing project must be reused"
        assert msg["params"]=={"idempotencyKey":"ascin-flows-project-v1","name":"Ascin Flows","roots":[]}
        emit(id=msg["id"],result={"project":{"id":"ascin-flow-fixture"}})
    elif method in ("thread/start","thread/resume"):
        p=msg["params"]
        developer_instructions = p.get("developerInstructions", "")
        title=None
        title_attempted=False
        creating=method=="thread/start"
        released=Path("../released-threads")
        if creating:
            assert not p["ephemeral"]
            if headless:
                assert "projectId" not in p
                thread_id="fixture-"+secrets.token_hex(12)
            else:
                assert p["projectId"]==(configured_project or "ascin-flow-fixture")
                thread_id="fixture-"+Path.cwd().name
        else:
            thread_id=p["threadId"]
            assert thread_id.startswith("fixture-") and "projectId" not in p
            assert (released/thread_id).is_file()
            if (busy_mediator or locked_continuation) and (Path("../busy-threads")/thread_id).is_file():
                emit(id=msg["id"],error={"code":-32000,"message":f"thread {thread_id} already has an active writer"})
                continue
            if (Path("../archived-threads")/thread_id).is_file():
                emit(id=msg["id"],error={"code":-32000,
                    "message":f"session {thread_id} is archived. Run thread/unarchive first."})
                continue
        emit(id=msg["id"],result={"thread":{"id":thread_id,"projectId":configured_project or "ascin-flow-fixture"},
                                "model":p["model"],"reasoningEffort":p["config"]["model_reasoning_effort"]})
    elif method=="thread/read":
        assert headless
        emit(id=msg["id"],result={"thread":{"id":msg["params"]["threadId"],"status":{"type":"idle"}}})
    elif method=="thread/turns/list":
        assert headless
        file = rollouts/msg["params"]["threadId"]
        emit(id=msg["id"],result={"data":[json.loads(file.read_text())] if file.exists() else []})
    elif method=="thread/name/set":
        assert not headless
        assert creating and msg["params"]["threadId"]==thread_id
        retry=title_attempted
        title_attempted=True
        if context["stage"]=="Scoper" and not retry:
            emit(id=msg["id"],error={"code":-32000,"message":"rollout is empty"})
        else:
            title=msg["params"]["name"]
            role={"Repair":"Implementer","AcceptProduction":"Production-Acceptor","ProductionDeployer":"Production-Deployer",
                  "implementer":"Implementer","repair":"Implementer","migration_mediation":"Mediator","plan_checks":"Implementer","migrator":"Migrator","review":"Reviewer","test_deployer":"Batch Test Deployer",
                  "accept_combined":"Batch Test Acceptor"}.get(context["stage"],context["stage"])
            counts_path=Path("../role-thread-numbers.json")
            counts=json.loads(counts_path.read_text()) if counts_path.exists() else {}
            number=counts.get(role,0)+1
            assert title==f"{role}_{number}",(title,role,number)
            counts[role]=number
            counts_path.write_text(json.dumps(counts))
            emit(id=msg["id"],result={})
            if retry:
                continue
    elif method=="thread/unsubscribe":
        assert msg["params"]["threadId"]==thread_id
        released.mkdir(exist_ok=True)
        (released/thread_id).touch()
        emit(id=msg["id"],result={"status":"unsubscribed"})
    elif method=="turn/interrupt":
        emit(id=msg["id"],result={})
        emit(method="turn/completed",params={"threadId":thread_id,"turn":{"id":"turn","status":"interrupted"}})
    elif method=="turn/start":
        text=msg["params"]["input"][0]["text"]
        resumed=text.startswith("Continue the interrupted assignment") or (
            "Continue the same assignment from these settled case receipts" in text)
        raw = text[text.index("{"):]
        context, end = json.JSONDecoder().raw_decode(raw)
        minimal = set(context) == {"job", "task", "context"}
        if minimal:
            assert len(raw[:end].encode()) <= 1024
            context["stage"] = context["task"].split(": ", 1)[0].removeprefix("Batch ")
            assert context["stage"] in TASK_INPUTS or context["stage"] in BATCH_INPUTS, context
        if os.environ.get("ASCIN_TEST_COMPOSITION_REPAIR") == "1" and context["stage"] == "repair":
            assert "During repair" in developer_instructions and "not a completed candidate" in developer_instructions, developer_instructions
        # The lost-reply scenario deliberately cannot read tools before turn
        # acknowledgement. Its harness selects this failure independently.
        if context["stage"] == "Tester" and (context.get("request") == "Exercise a lost turn-start reply."
                or (minimal and os.environ.get("ASCIN_SCRIPTED_LOST_START") == "1")):
            # A turn can exist at the provider even though the reply never arrived.
            (rollouts/thread_id).write_text(json.dumps({"id":"turn","status":"inProgress"}))
            sys.exit(0)
        emit(id=msg["id"],result={"turn":{"id":"turn"}})
        assert title is None
        lease_case = os.environ.get("ASCIN_TEST_LEASED_CASE")
        program = assignment_program(context, lease_case)
        pause_after_artifact = not lease_case and not resumed and context["stage"] == "Tester"
        step=next(program)
        count=100
        if creating and not headless:
            continue
    elif "result" in msg and msg.get("id",0)>=100:
        receipt=json.loads(msg["result"]["contentItems"][0]["text"])
        assert (receipt["state"]=="succeeded"
                or (context.get("request", "").startswith("Rehearse queued routing")
                    and step[0] == "case_route_v1" and receipt["state"] == "failed")
                or (os.environ.get("ASCIN_TEST_COMPOSITION_REPAIR") == "1" and context["stage"] == "repair"
                    and receipt["state"] == "failed" and step[0] == "receipt_inspect_v1")
                or (context["stage"] == "Deployer" and step == (
                    "receipt_inspect_v1", {"invocation":"manual-observe"})
                    and receipt["state"] == "failed" and "outside job authority" in receipt.get("detail", ""))
                or (context.get("unexpected_halt", {}).get("kind") == "provider"
                    and receipt["state"] == "failed")), receipt
        if (pause_after_artifact and step[0] == "artifact_put_v1"
                and not context.get("request", "").startswith("Rehearse queued routing")
                and context.get("request") != "Exercise a provider halt after saving evidence."):
            if disconnect_worker:
                failure = {"id":"turn","status":"failed","error":{"message":"Synthetic response disconnect.",
                           "codexErrorInfo":{"responseStreamDisconnected":{"httpStatusCode":None}}}}
                (rollouts/thread_id).write_text(json.dumps(failure))
                released.mkdir(exist_ok=True)
                (released/thread_id).touch()
                sys.exit(0)
            usage = {"totalTokens":8000000,"inputTokens":7900000,"cachedInputTokens":100000,"outputTokens":100000}
            for _ in range(2):
                emit(method="thread/tokenUsage/updated",params={"threadId":thread_id,"turnId":"turn",
                     "tokenUsage":{"total":usage,"last":usage}})
            continue
        try:
            step=program.send(receipt)
            count+=1
        except StopIteration:
            finished = {"id":"turn","status":"completed"}
            if context.get("request") == "Exercise a provider halt after saving evidence." and context["stage"] == "Tester":
                finished.update(status="failed",error={"message":"Synthetic provider policy stop.",
                                                        "codexErrorInfo":"cyberPolicy"})
            emit(method="turn/completed",params={"threadId":thread_id,"turn":finished})
            continue
    else:
        continue
    if method in ("turn/start","thread/name/set") or "result" in msg:
        emit(id=count,method="item/tool/call",params={"threadId":thread_id,"turnId":"turn","tool":step[0],"arguments":step[1],"callId":str(count)})
