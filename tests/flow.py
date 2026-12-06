"""Rehearse a managed feature via separate Core, Flow and a disposable deployment receiver."""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

from git_pin import HUB, PROJECT
sys.path.insert(0,str(PROJECT/"flow"))
from ascin_flow import Client, batch_definitions, batch_route, digest as definition_digest
from enroll import enroll, enroll_native_delivery, enroll_disposable_approver
from native_release import invoke, reviewed_candidate
from native_batch import BatchTargets, CanonicalGit
from native_receiver import receiver_heartbeat
from evidence_verification import verify_context_read
from role_briefs import check_new_case
import originating_thread as thread
from thread_relay import CodexApp, ThreadRelay, codex_proxy, open_posts


def exercise_managed_followups(admin, flow, owner, state, first_batch):
    """Verify durable dispatch and placement with pre-settled case evidence on isolated Core."""
    def accepted(db, issue, *, new_origin=False):
        if new_origin:
            db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'flow.start.v1','succeeded','feature','{}','{}')",(issue,))
        receipt = issue+"-accepted"
        report = receipt+"-report"
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'agent.provision.v1','succeeded','feature','{}','{}')",(receipt,))
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'case.report.v1','succeeded','feature','{}',?)",
                   (report,json.dumps({"outcome":"passed","detail":"Pre-settled follow-up fixture acceptance.","evidence":[]})))
        db.execute("INSERT INTO occurrences VALUES(?,?,NULL,?,'flow-route','flow-acceptor','{}',?)",
                   (receipt,issue,"a"*64,report))
        db.execute("INSERT INTO production_eligibility VALUES(?,?)",
                   (issue,json.dumps({"issue":issue,"disposable_occurrence":receipt,"disposable_acceptance":report})))
    from contextlib import closing
    plan = {"units":[{"key":"interface","scope":"Keep interface behavior."},
                     {"key":"storage","scope":"Keep storage behavior.","dependencies":["interface"]}],
            "reason":"This accepted change contains two separately deliverable components."}
    with closing(sqlite3.connect(state)) as db, db:
        accepted(db,"split-source",new_origin=True)
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('split-report','case.report.v1','succeeded','feature','{}',?)",
                   (json.dumps({"outcome":"passed","detail":json.dumps(plan)}),))
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('split-batcher','agent.provision.v1','succeeded','feature','{}','{}')")
        db.execute("INSERT INTO occurrences VALUES('split-batcher','split-source','split-source-accepted',?,'flow-route','flow-batcher',?,'split-report')",
                   ("a"*64,json.dumps({"role":"batcher.flow.v1"})))
        accepted(db,"deferred-source",new_origin=True)
        db.execute("INSERT INTO batch_deferrals VALUES(?,99,'deferred-source','Resolve a missing schema decision.','Mediator')",(first_batch,))
    try:
        owner.call("PUT","/batch-followups/split-source",{"report":"split-report"})
    except HTTPError as error:
        assert error.code==403,error.read()
    else:
        raise AssertionError("owner bypassed the scoped dispatcher")
    group = flow.call("PUT","/batch-followups/split-source",{"report":"split-report"})
    assert flow.call("PUT","/batch-followups/split-source",{"report":"split-report"}) == group
    deferred = flow.call("PUT","/batch-followup-queue")
    assert deferred["parent"]=="deferred-source"
    assert flow.call("PUT","/batch-followup-queue") is None
    with closing(sqlite3.connect(state)) as db, db:
        children = [row[0] for row in db.execute("SELECT child FROM batch_followup_children WHERE group_id=? ORDER BY position",
                                                (group["group"],))]
        replacement = db.execute("SELECT child FROM batch_followup_children WHERE group_id=?",
                                 (deferred["group"],)).fetchone()[0]
        assert flow.call("GET","/batch-followup-child/"+replacement)["kind"]=="Mediator"
        assert len(children)==2
        accepted(db,children[0])
    assert flow.call("PUT","/batch-followup-queue") is None
    with closing(sqlite3.connect(state)) as db, db:
        accepted(db,children[1])
        accepted(db,replacement)
    done = flow.call("PUT","/batch-followup-queue")
    assert done["children"]==children
    assert admin.call("GET","/batch-jobs/"+done["batch"])["issues"]==children
    assert flow.call("PUT","/batch-followup-queue")["children"]==[replacement]
    assert flow.call("PUT","/batch-followup-queue") is None
    print("Verified managed split and deferral dispatch with independently accepted child receipts.")


def verify_repair_transport(admin, root, batch, candidate, failed_composition):
    from role_context import BATCH_IMPLEMENTER_BRIEF, BATCH_MEDIATOR_BRIEF
    proof = batch["proof"]
    assert proof["source"] == candidate and proof["review"]["outcome"]["outcome"] == "passed", batch
    assert len(proof["repairs"]) == 1, proof
    repair = proof["repairs"][0]
    assert repair["checkpoint"] != candidate
    content = subprocess.check_output(["git", "-C", root/"source", "show", candidate+":counter.py"], text=True)
    assert content.startswith("def count():\n    return 2\n")
    assert content.count("# retained context\n") == 12000 and len(content.encode()) > 128*1024
    assert "<<<<<<<" not in content
    failed = admin.call("GET", "/invocations/" + failed_composition)
    assert failed["state"] == "failed" and "source read temporarily unavailable" in failed["detail"], failed
    recoveries = proof["composition_recoveries"]
    assert [entry["hold"]["step"] for entry in recoveries] == ["compose", "repair"], recoveries
    for entry in recoveries:
        assignment = admin.call("GET", "/assignments/" + entry["mediation"]["occurrence"])
        assert assignment["settings"]["brief_revision"] == BATCH_MEDIATOR_BRIEF, assignment
        assert "composition execution" in assignment["settings"]["purpose"]
    with sqlite3.connect(root/"core"/"coordination.sqlite") as db:
        rows = db.execute("SELECT o.id,o.request,c.result FROM occurrences o JOIN calls c ON c.id=o.report WHERE json_extract(o.request,'$.role')='batch-implementer.flow.v2'").fetchall()
        repaired = []
        blocked = []
        for occurrence, raw, report in rows:
            request = json.loads(raw)
            context = request.get("individual_context") or json.loads(request["instructions"])
            if context["stage"] != "repair":
                continue
            settings = admin.call("GET", "/assignments/" + occurrence)["settings"]
            assert settings["brief_revision"] == BATCH_IMPLEMENTER_BRIEF
            assert "not a completed candidate" in settings["purpose"]
            report = json.loads(report)
            (repaired if report["outcome"] == "passed" else blocked).append(occurrence)
        assert len(repaired) == len(blocked) == 1, (repaired, blocked)
        reads = db.execute("SELECT c.state,c.input,c.result,c.detail FROM assignment_calls a JOIN calls c ON c.id=a.invocation WHERE a.assignment=? AND c.tool='source.read.v1'", repaired).fetchall()
        assert reads and all(state == "succeeded" for state, *_ in reads), reads
        context_reads=db.execute("SELECT c.input FROM assignment_calls a JOIN calls c ON c.id=a.invocation\n"
            "WHERE a.assignment=? AND c.tool='case.record.read.v1' AND c.state='succeeded'",repaired).fetchall()
        assert any(json.loads(row[0]).get('section')==f'reviewed/assignment-{repaired[0]}/task'
                   for row in context_reads),context_reads
        retrieved = sum(len(json.loads(result)["content"].encode()) for _,_,result,_ in reads)
        assert 0 < retrieved <= 65536, retrieved
        denied = db.execute("SELECT c.detail FROM assignment_calls a JOIN calls c ON c.id=a.invocation WHERE a.assignment=? AND c.tool='receipt.inspect.v1' AND c.state='failed'", blocked).fetchall()
        assert denied and any("outside job authority" in row[0] for row in denied), denied
    print(json.dumps({"repair_transport":{"retrieved_bytes":retrieved,"repairs":1,"mediations":2,
        "candidate":candidate,"independent_review":proof["review"]["report"]}}),flush=True)


def exercise(root, automatic=False, patch_only=False, batching=False, legacy_batch=False,
             unexpected_halt=False, archived_lane=False, headless=False, disconnect_worker=False,
             lost_start=False, flow_launcher=None, busy_writer=False, locked_continuation=False,
             repair_transport=False):
    repo=root/"source"
    repo.mkdir()
    def git(*args):
        return subprocess.check_output(["git","-C",repo,*args],text=True).strip()
    git("init","-qb","main")
    (repo/"counter.py").write_text("def count():\n    return 1\n")
    (repo/"src").mkdir()
    (repo/"src/lib.rs").write_text("pub const MIGRATIONS: [u32; 1] = [1];\n")
    (repo/"Cargo.toml").write_text('[package]\nname="preflight-fixture"\nversion="0.1.0"\nedition="2021"\n')
    (repo/"src/main.rs").write_text('fn main() { println!("{}", preflight_fixture::MIGRATIONS.len()); }\n')
    with (repo/"Cargo.toml").open("a") as manifest:
        manifest.write('\n[[bin]]\nname = "ascin"\npath = "src/main.rs"\n')
    (repo/"Cargo.lock").write_text('version = 4\n\n[[package]]\nname = "preflight-fixture"\nversion = "0.1.0"\n')
    git("add",".")
    git("-c","user.name=Fixture","-c","user.email=f@example.invalid","commit","-qm","baseline")
    base=git("rev-parse","HEAD")
    git("update-ref","refs/ascin/pins/"+base,base)
    git("-c","user.name=Fixture","-c","user.email=f@example.invalid","commit","--allow-empty","-qm","same tree")
    assert git("rev-parse","HEAD")!=base and git("rev-parse","HEAD^{tree}")==git("rev-parse",base+"^{tree}")
    token=secrets.token_hex(32)
    def launch_core(port="0"):
        worker_env = {"ASCIN_SCRIPTED_BUSY_MEDIATOR":"1","ASCIN_CODEX_REUSE_PROJECT_THREADS":"1",
                      "ASCIN_CODEX_PROJECT_ID":"fixture-project","ASCIN_CODEX_OPEN_PROJECT_THREADS":"0"} if busy_writer else {}
        return subprocess.Popen([HUB,repo,root/"core"],stdout=subprocess.PIPE,text=True,env={**os.environ,**worker_env,
            "ASCIN_PORT":port,"ASCIN_TOKEN":token,"ASCIN_SERVING_SOURCE":base,"ASCIN_SERVING_REPOSITORY":str(repo),
            "ASCIN_CODEX_BIN":str(PROJECT/"tests/flow_provider.py"),
            "ASCIN_CODEX_HEADLESS_WORKERS":"1" if headless else "0",
            "ASCIN_SCRIPTED_LOCKED_CONTINUATION":"1" if locked_continuation else "0",
            "ASCIN_SCRIPTED_DISCONNECT":"1" if disconnect_worker else "0",
            "ASCIN_SCRIPTED_LOST_START":"1" if lost_start else "0",
            "ASCIN_TEST_COMPOSITION_REPAIR":"1" if repair_transport else "0"})
    heartbeats=ExitStack()
    core=launch_core()
    flow=None
    relay=None
    try:
        url=core.stdout.readline().strip()
        admin=Client(url,token)
        keys=root/"keys"
        route=PROJECT/"flow"/("patch-maintenance.json" if patch_only else "native-maintenance.json")
        thread_id=os.environ.get("ASCIN_TEST_ORIGIN_THREAD")
        relay_token=secrets.token_hex(32) if thread_id else None
        os.environ["ASCIN_TOKEN"]=token
        definition=json.loads(route.read_text())
        if patch_only:
            # Exercise the pre-recipe patch route, as pinned by cases already in flight.
            definition.pop("installed_checks", None)
            definition.pop("route_overrides", None)
            route=root/"legacy-patch-maintenance.json"
            route.write_text(json.dumps(definition))
        if batching:
            definition=batch_route(definition)
        enroll(url,keys,definition,
               thread_relay_digest=hashlib.sha256(relay_token.encode()).hexdigest() if relay_token else None)
        del os.environ["ASCIN_TOKEN"]
        if thread_id:
            socket=Path(os.environ["ASCIN_TEST_APP_SOCKET"])
            account=os.environ["ASCIN_TEST_APP_ACCOUNT"]
            binary=os.environ.get("ASCIN_TEST_APP_CODEX", "codex")
            app=CodexApp(lambda: codex_proxy(binary,socket),account,thread_id)
            private, public = root/"thread-signing.pem", root/"thread-public.pem"
            subprocess.run(["openssl","genpkey","-algorithm","EC","-pkeyopt","ec_paramgen_curve:P-256",
                            "-out",str(private)],check=True)
            subprocess.run(["openssl","pkey","-in",str(private),"-pubout","-out",str(public)],check=True)
            relay=ThreadRelay(app,"flow-rehearsal","owner",public,open_posts(root/"thread-relay.sqlite"),url)
            relay_receiver=Client(url+"/receivers/"+thread.RECEIVER,relay_token)
            relay.health(relay_receiver)
            admin.call("PUT",f"/connectors/{thread.RECEIVER}/1/select",{})
        def member(name):
            return Client(url,(keys/name).read_text())
        flow_client=member("flow-route")
        security=member("flow-security-admin")
        owner_key=secrets.token_hex(32)
        admin.call("PUT","/participants/owner",{"receiver":"flow","role":"monitor.v1","token_sha256":hashlib.sha256(owner_key.encode()).hexdigest()})
        owner=Client(url,owner_key)
        owner.call("PUT","/jobs/feature",{"job_type":"ascin.monitor.v1","receiver":"flow"})
        start={"job":"feature","tool":"flow.start.v1","input":{"request":"Return a count of two."}}
        def reject(code,fn):
            try:fn()
            except HTTPError as error:assert error.code==code,error.read()
            else:raise AssertionError("expected rejection")
        reject(403,lambda:owner.call("PUT","/invocations/feature-one",start))
        for verb in ("start","status"):
            security.call("PUT","/grants/permit-"+verb,{"recipient":"owner","job":"feature","tool":"flow."+verb+".v1"})
        if relay:
            start["input"]["originating_thread"]=relay.enroll(thread_id,"feature","feature-one",private)
        # An independently enrolled deployment target exercised through normal Core calls.
        admin.call("PUT","/connectors/target/1",{"endpoint":"https://target.invalid","credential_ref":"target","expected_site":"test"})
        secret=secrets.token_hex(32)
        admin.call("PUT","/receivers/target/credential",{"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
        target=Client(url+"/receivers/target",secret)
        target.call("PUT","/connectors/1/health",{"connected":True,"reported_site":"test"})
        admin.call("PUT","/connectors/target/1/select",{})
        os.environ["ASCIN_TOKEN"]=token
        deployer=enroll_native_delivery(url,keys,"target")
        if automatic:
            enroll_disposable_approver(url,keys,"target")
            approver=member("flow-disposable-approver")
            reject(403,lambda:approver.call("PUT","/grants/no-production",{
                "recipient":"flow-native-delivery","tool":"maintenance.promote.v1","job":"flow-deployment"}))
            reject(403,lambda:approver.call("PUT","/grants/no-wildcard-publication",{
                "recipient":"flow-implementer","tool":"case.publish.v1","single_use":True}))
        del os.environ["ASCIN_TOKEN"]

        def launch():
            command=[sys.executable,"-B",PROJECT/"flow/ascin_flow.py",url,"flow",root/"flow.sqlite",route]
            env={**os.environ,"ASCIN_FLOW_TOKEN":(keys/"flow-route").read_text(),"ASCIN_RECEIVER_TOKEN":(keys/"flow-receiver").read_text(),
                 "ASCIN_FLOW_DELIVERY_TOKEN":deployer.token,"ASCIN_FLOW_COMPILER_TOKEN":member("flow-compile").token}
            if relay:
                command.extend(["--thread-public-key",str(public)])
                env["ASCIN_FLOW_THREAD_DELIVERY_TOKEN"]=member(thread.DELIVERY).token
            if batching:
                command.append("--batch-delivery")
            if automatic:
                command.append("--automatic-disposable")
                env["ASCIN_DISPOSABLE_APPROVER_TOKEN"] = approver.token
            return flow_launcher(command,env,root,target,admin) if flow_launcher else subprocess.Popen(command,env=env)

        def effect_tools(assignment):
            # Selective bootstrap/restart adds read-only calls. Require all of
            # them to settle; keep the exact mutating/check/report sequence.
            calls = [admin.call("GET", "/invocations/" + call) for call in assignment["calls"]]
            reads = {"case.record.read.v1", "receipt.inspect.v1"}
            assert all(call["state"] == "succeeded" for call in calls), calls
            return [call["tool"] for call in calls if call["tool"] not in reads]

        def case_status(invocation):
            path="/invocations/"+invocation
            response=owner.call("PUT",path,{"tool":"flow.status.v1","job":"feature","input":{"issue":"feature-one"}})
            for _ in range(100):
                if response["state"]=="succeeded":
                    return response["result"]
                time.sleep(.05)
                response=owner.call("GET",path)
            raise AssertionError(response)
        flow=launch()
        # Core's selected connector health expires after 90 seconds. The
        # scripted receiver must keep its lease while slow guest stages run.
        heartbeats.enter_context(receiver_heartbeat(target,"test"))
        if lost_start:
            start["input"]["request"] = "Exercise a lost turn-start reply."
        elif unexpected_halt:
            start["input"]["request"] = "Exercise a provider halt after saving evidence."
        owner.call("PUT","/invocations/feature-one",start)
        if unexpected_halt or lost_start:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                state = case_status("halt-check-" + secrets.token_hex(4))
                if state.get("state") == "waiting" and state.get("stage") == "Mediator":
                    break
                time.sleep(.4)
            else:
                raise AssertionError(state)
            assert state["last_halt"]["stage"] == "Tester", state
            assert [step["stage"] for step in state["steps"]] == ["Scoper", "Tester", "Mediator"], state
            stopped, reviewed = [step["receipt"] for step in state["steps"][1:]]
            assert stopped.get("report_id") is None and reviewed["report_only_halt"] == stopped["id"]
            assert stopped["halt"]["classification"] == ("unknown" if lost_start else "policy"), stopped
            stopped_assignment = admin.call("GET","/assignments/"+stopped["id"])
            assert stopped_assignment["worker_session"]["attempt"] == 1
            if lost_start:
                assert stopped_assignment["worker_session"]["phase"] == "starting"
                assert stopped_assignment["calls"] == []
            reject(409,lambda:owner.call("PUT",f"/assignments/{stopped['id']}/continue/policy-extension"))
            assert reviewed["scope_gate"]["question"] == "Record a disposition pending provider review.", reviewed
            assert len(reviewed["exports"]) == (1 if lost_start else 2), reviewed
            flow.terminate()
            flow.wait(10)
            flow = launch()
            assert case_status("halt-restart")["steps"] == state["steps"]
            owner.call("PUT", "/occurrences/" + reviewed["id"] + "/continue", "Request provider review.")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                state = case_status("halt-disposition-" + secrets.token_hex(4))
                if state["state"] == "blocked":
                    break
                time.sleep(.4)
            else:
                raise AssertionError(state)
            assert len(state["steps"]) == 3 and state["last_halt"]["receipt"] == stopped["id"], state
            assert state["case_sources"]["owner_decisions"] == [
                {"parent":reviewed["id"], "decision":"Request provider review."}], state
            reject(409, lambda: flow_client.call("PUT", "/occurrences/halt-invalid-retry", {
                "issue":"feature-one", "definition":reviewed["definition"], "parent":reviewed["id"],
                "worker":"flow-tester", "role":"tester.flow.v1", "instructions":"Resume the stopped work."
            }))
            label = "lost turn-start reply" if lost_start else "provider policy stop"
            print(f"Verified {label}, one Mediator assignment across restart and a disposition without retry.")
            return
        stopped=False
        outstanding=False
        stale_granted=None
        continued=False
        scope_answers=set()
        scope_proof=None
        relay_ack=None
        deployed=None
        artifact=None
        advanced_main=None
        state={}
        recovery = {}
        exercise_recovery = not batching and not relay
        # A complete feature passes through many expensive stage assignments.
        # Keep the stall deadline for one assignment and a separate upper bound
        # for the rehearsal, including when the enrolled guest is CPU-emulated.
        overall_deadline = time.monotonic() + 600
        progress_deadline = time.monotonic() + 75
        highest_position = -1
        while time.monotonic() < min(overall_deadline, progress_deadline):
            assert flow.poll() is None,flow.returncode
            if not (root/"flow.sqlite").exists():
                time.sleep(.05);continue
            with sqlite3.connect(root/"flow.sqlite") as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='steps'").fetchone():
                    time.sleep(.05)
                    continue
                rows=db.execute("SELECT id,stage,state,detail,position FROM issues").fetchall()
                history=[json.loads(r[0]) for r in db.execute("SELECT result FROM steps WHERE result IS NOT NULL ORDER BY position")]
            if not rows:
                time.sleep(.05);continue
            issue,stage,status,detail,position=rows[0]
            state=rows[0]
            if position > highest_position:
                highest_position = position
                progress_deadline = time.monotonic() + 75
            if status=="blocked":raise AssertionError(state)
            if busy_writer:
                mediation = [r for r in history if r["stage"] == "Mediator"]
                if len(mediation) == 2:
                    first, second = [admin.call("GET","/assignments/"+r["id"]) for r in mediation]
                    assert second["state"] == "succeeded" and second["worker_session"]["fresh_thread"], second
                    assert second["session"] != first["session"] and second["worker_session"]["attempt"] >= 2
                    assert (root/"core"/"sessions"/"busy-threads"/first["session"]).is_file()
                    assert effect_tools(second) == ["case.report.v1"] and mediation[1]["report"]["outcome"] == "passed"
                    print("A busy Mediator reservation expired and the same assignment reported once on a fresh thread.")
                    return
            if relay:
                relay_ack=relay.receive(relay_receiver) or relay_ack
            if scope_proof:
                gate, before, pins, post, text = scope_proof
                successors=[r for r in history if r["parent"]==gate["id"]]
                if successors:
                    after=case_status("scope-resumed")
                    assert len(successors)==1 and successors[0]["issue"]==before["id"]==after["id"]
                    assert before["digest"]==after["digest"]
                    [resumed_step]=[step for step in after["steps"]
                                    if step["receipt"] and step["receipt"]["id"]==successors[0]["id"]]
                    assert resumed_step["position"]==before["position"]
                    assert admin.call("GET","/jobs/"+gate["job"])["source_commits"]==pins
                    assert before["case_sources"]["evidence"]
                    assert all(e in after["case_sources"]["evidence"] for e in before["case_sources"]["evidence"])
                    assert [decision for decision in after["case_sources"]["owner_decisions"]
                            if decision["parent"]==gate["id"]]==[
                                {"parent":gate["id"],"decision":"The expected count is two."}]
                    with app.connect() as rpc:
                        saved=app.read_thread(rpc,history=True)
                    matches=[item["id"] for turn in saved["turns"] for item in turn["items"]
                             if item["type"]=="userMessage" and any(
                                 part.get("text")==text for part in item["content"])]
                    assert matches==[post["follow_up"]]
                    delivery=admin.call("GET","/invocations/"+relay_ack["id"])
                    assert delivery["state"]=="succeeded" and delivery["result"]==post
                    print(json.dumps({"app_item":post,"relay_receipt":delivery["id"],
                                      "core_gate":gate,"flow_status":after,
                                      "saved_pins":pins,"successor":successors[0]["id"]}),flush=True)
                    return
            if history and history[-1]["report"]["outcome"]=="clarification" and history[-1]["id"] not in scope_answers:
                gate_id=history[-1]["id"]
                gate=owner.call("GET","/occurrences/"+gate_id)
                assert gate["scope_gate"]=={
                    "role":"scoper.flow.v1", "question":history[-1]["report"]["detail"],
                    "decisions":[{"type":"string","non_blank":True,"max_bytes":4096}],
                }
                if relay:
                    notice=thread.packet_id(issue,gate_id)
                    posted=relay.posts.execute("SELECT content,item FROM follow_ups WHERE notice=?",(notice,)).fetchone()
                    if not posted or not posted[1]:
                        time.sleep(.06)
                        continue
                    before=case_status("scope-waiting")
                    assert before["state"]=="waiting" and before["owner_scope_notices"]==[{"gate":gate_id,"packet":notice}]
                    pins=admin.call("GET","/jobs/"+gate["job"])["source_commits"]
                    assert pins
                path="/occurrences/"+gate_id+"/continue"
                answer="The expected count is two."
                reject(403,lambda:flow_client.call("PUT",path,answer))
                owner.call("PUT",path,answer)
                owner.call("PUT",path,answer)
                decided=owner.call("GET","/occurrences/"+gate_id)
                assert not decided["awaiting_owner"] and decided["continuation"]==answer
                scope_answers.add(gate_id)
                if relay:
                    reject(409,lambda:owner.call("PUT",path,"A different answer."))
                    binding,text=json.loads(posted[0])
                    assert binding["thread"]==thread_id and text.endswith("\n\n"+gate["scope_gate"]["question"])
                    scope_proof=(decided,before,pins,{"notice":notice,"thread":thread_id,"follow_up":posted[1]},text)
            if status=="waiting" and detail.startswith("job token allowance exhausted") and not continued:
                assignment=detail.rsplit(" ",1)[-1]
                before=admin.call("GET","/assignments/"+assignment)
                assert before["state"]=="allowance-paused" and effect_tools(before)==["artifact.put.v1"],before
                path=f"/assignments/{assignment}/continue/test-extension"
                if headless:
                    flow.terminate()
                    flow.wait(10)
                    core.terminate()
                    core.wait(10)
                    core=launch_core(url.rsplit(":",1)[-1])
                    assert core.stdout.readline().strip() == url
                    flow=launch()
                    assert admin.call("GET","/assignments/"+assignment)["session"] == before["session"]
                if archived_lane:
                    archived = root/"core"/"sessions"/"archived-threads"/("fixture-"+assignment)
                    archived.parent.mkdir(exist_ok=True)
                    archived.touch()
                if locked_continuation:
                    busy = root/"core"/"sessions"/"busy-threads"/before["session"]
                    busy.parent.mkdir(exist_ok=True)
                    busy.touch()
                reject(403,lambda:flow_client.call("PUT",path))
                owner.call("PUT",path)
                owner.call("PUT",path)
                if archived_lane:
                    for _ in range(30):
                        queued = admin.call("GET","/assignments/"+assignment)
                        if queued["settings"].get("role_thread_archive_failure"):
                            break
                        time.sleep(.25)
                    else:
                        raise AssertionError(queued)
                    assert queued["state"] == "queued" and queued["calls"] == before["calls"], queued
                    archived.unlink()
                    flow.terminate()
                    flow.wait(10)
                    flow = launch()
                usage=admin.call("GET","/assignments/"+assignment)["allowance"]
                assert usage["assignment_tokens"]==8_000_000 and usage["job_tokens_left"]==8_000_000,usage
                continued=True
            if patch_only and stage == "Acceptor" and status == "waiting":
                blocked = history[-1]
                assert blocked["awaiting_owner"] and not blocked["awaiting_mediator"], blocked
                owner.call("PUT", "/occurrences/"+blocked["id"]+"/continue", "Use the settled verification receipt.")
            if headless and stage == "Coder":
                [tester] = [r for r in history if r["stage"] == "Tester"]
                completed = admin.call("GET","/assignments/"+tester["id"])
                worker = completed["worker_session"]
                assert completed["state"] == "succeeded" and worker["mode"] == "headless", completed
                assert worker["phase"] == "settled" and worker["attempt"] >= 2, worker
                sessions = root/"core"/"sessions"
                assert effect_tools(completed) == ["artifact.put.v1","case.check.v1","case.report.v1"]
                assert not (sessions/"role-thread-numbers.json").exists()
                assert (sessions/"released-threads"/completed["session"]).exists()
                if disconnect_worker or locked_continuation:
                    assert worker["replaced"] and worker["retired_session"] != completed["session"], completed
                    if locked_continuation:
                        assert busy.exists() and worker["fresh_thread"] and worker["retired_session"] == before["session"]
                else:
                    assert completed["session"] == before["session"] and not worker.get("replaced"), completed
                    assert completed["allowance"]["assignment_tokens"] == 8_000_000
                    assert worker["usage"]["turn"]["cachedInputTokens"] == 100000
                scoper_sessions = [admin.call("GET","/assignments/"+record["id"])["session"]
                                   for record in history if record["stage"] == "Scoper"]
                assert len(scoper_sessions) >= 2 and len(set(scoper_sessions)) == 1, scoper_sessions
                assert completed["session"] not in scoper_sessions
                owner.call("PUT","/jobs/feature/cancel")
                print("Verified headless checkpoint continuation, one retained artifact write and case closure.")
                return
            if archived_lane and stage == "Coder":
                [tester] = [r for r in history if r["stage"] == "Tester"]
                assert tester["id"] == assignment and tester["state"] == "succeeded", tester
                recovered = admin.call("GET","/assignments/"+assignment)
                assert recovered["settings"]["role_thread_archive_failure"] == (
                    f"thread/resume: session fixture-{assignment} is archived. Run thread/unarchive first."
                ), recovered
                assert effect_tools(recovered) == ["artifact.put.v1","case.check.v1","case.report.v1"], recovered
                assert len([r for r in history if r["stage"]=="Mediator"]) == 1, history
                print("Verified the restored desktop lane resumed the same assignment once after a restart.")
                return
            failures=[r for r in history if r["report"]["outcome"]=="failed"]
            if len(failures)==2 and status=="waiting" and stage=="Coder":
                path="/occurrences/"+failures[-1]["id"]+"/continue"
                gate = admin.call("GET","/occurrences/"+failures[-1]["id"])
                assert gate["repeated_blocker"]["previous_report"] == failures[0]["report_id"]
                assert gate["repeated_blocker"]["report"] == failures[-1]["report_id"]
                assert failures[0]["report"]["detail"] != failures[-1]["report"]["detail"]
                reject(403,lambda:flow_client.call("PUT",path,"Continue after two failed reviews."))
                owner.call("PUT",path,"Continue after two failed reviews.")
                owner.call("PUT",path,"Continue after two failed reviews.")
                decided = admin.call("GET","/occurrences/"+failures[-1]["id"])
                assert not decided["awaiting_owner"] and decided["repeated_blocker"] == gate["repeated_blocker"]
            if stage=="Reviewer" and not stopped:
                if patch_only:
                    (repo/"integration-only.txt").write_text("Independent work on main.\n")
                    git("add", "integration-only.txt")
                    git("-c", "user.name=Fixture", "-c", "user.email=f@example.invalid", "commit", "-qm", "advance integration")
                    advanced_main=git("rev-parse", "HEAD")
                flow.kill();flow.wait(5)
                check_new_case(root, route, admin, owner, flow_client,
                               Client(url+"/receivers/flow",member("flow-receiver").token))
                # Modern handoffs pin their decision index. Preserve that durable
                # index across restart; legacy backfill has its own focused test.
                with sqlite3.connect(root/"flow.sqlite") as db:
                    saved_decisions = db.execute(
                        "SELECT parent,decision FROM case_decisions WHERE issue=? ORDER BY position,parent",
                        (issue,),
                    ).fetchall()
                    assert saved_decisions, "the authenticated owner answer must be durable before restart"
                assert owner.call("PUT","/invocations/feature-one",start)["state"]=="succeeded"
                # Core remains independently usable while Flow is down.
                owner.call("PUT","/jobs/manual",{"receiver":"flow","job_type":"ascin.monitor.v1"})
                manual={"tool":"maintenance.observe.v1","job":"flow-deployment","input":{"deployment_receipt":"manual"}}
                direct=deployer.call("PUT","/invocations/manual-observe",manual)
                claim=target.call("POST","/claim")
                assert claim["id"]==direct["id"]
                target.call("PUT","/outcomes/manual-observe",{"attempt":claim["attempt"],"outcome":{"online":True}})
                assert deployer.call("GET","/invocations/manual-observe")["result"]["online"]
                flow=launch();stopped=True
            if stage=="Implementer" and not outstanding and not automatic:
                failed, passed = [r for r in history if r["stage"]=="Compile"]
                assert failed["report"]["outcome"]=="failed" and "E0308" in failed["report"]["detail"]
                assert passed["report"]["outcome"]=="passed"
                assert failed["observed"]["commit"] != passed["observed"]["commit"]
                assert failed["observed"]["check"] != passed["observed"]["check"]
                previous = {"check":passed["observed"]["check"],"preflight":failed["id"]}
                if status=="waiting" and stale_granted is None:
                    admin.call("PUT","/grants/stale-publication",{"recipient":"flow-implementer","tool":"case.publish.v1",
                               "input":previous,"single_use":True})
                    stale_granted=time.monotonic()
                elif stale_granted is not None and time.monotonic()-stale_granted > .7:
                    assert status=="waiting" and detail=="required exact grant pending", state
                    assert not any(r["stage"]=="Implementer" for r in history)
                    admin.call("PUT","/grants/checked-publication",{"recipient":"flow-implementer","tool":"case.publish.v1",
                               "input":previous | {"preflight":passed["id"]},"single_use":True})
                    outstanding=True
            if stage=="Deploy" and not automatic:
                with sqlite3.connect(root/"flow.sqlite") as db:
                    saved=db.execute("SELECT input FROM steps WHERE issue=? AND position=?",(issue,position)).fetchone()
                if saved:
                    call=json.loads(saved[0])
                    admin.call("PUT","/grants/deliver-"+str(position),{"recipient":"flow-native-delivery","tool":call["tool"],
                        "job":call["job"],"input":call["input"],"single_use":True})
            attempt=target.call("POST","/claim")
            if attempt:
                verb=attempt["tool"]
                inputs=attempt["input"]
                if exercise_recovery and verb not in recovery:
                    recovery[verb] = attempt
                    observing = verb == "maintenance.observe.v1"
                    state = {"generation": 2 if observing else 1, "schema_version": 37}
                    result = {"error": "Fixture prerequisite unavailable.",
                              "target_evidence": {"phase": "observation" if observing else "preparation",
                                                  "before": {"serving": state}, "after": {"serving": state}}}
                    target.call("PUT","/outcomes/"+attempt["id"],{"attempt":attempt["attempt"],"outcome":result})
                    continue
                if verb=="maintenance.deploy.v1":
                    record=inputs["publication"]
                    if patch_only:
                        assert git("rev-parse", "HEAD") == advanced_main
                        assert record["base"] == base
                        assert inputs["publication_receipt"] == record["build"]
                    else:
                        assert git("rev-parse",record["reference"])==record["commit"]
                    _, verified = reviewed_candidate(admin, inputs["publication_receipt"], allow_preflight=patch_only)
                    assert verified == record
                    accepted_build=admin.call("GET","/invocations/"+record["build"])
                    assert accepted_build["tool"]=="coordination.preflight-build.v1"
                    timing=admin.call("GET","/invocations/"+record["build"]+"/timing")
                    assert timing["accepted_ms"] <= timing["started_ms"] <= timing["ended_ms"], timing
                    digest=accepted_build["artifact_sha256"]
                    assert digest and digest==record["artifact_sha256"]
                    payload=(root/"core/artifacts"/digest).read_bytes()
                    assert hashlib.sha256(payload).hexdigest()==digest
                    deployed,artifact=record["commit"],digest
                    executable=root/"installed"
                    executable.write_bytes(payload)
                    executable.chmod(0o700)
                    result={"commit":deployed,"artifact_sha256":artifact}
                else:
                    assert verb=="maintenance.observe.v1",attempt
                    path=root/"installed"
                    assert admin.call("GET","/invocations/"+inputs["deployment_receipt"])["result"]["commit"]==deployed
                    observed=subprocess.check_output([path],text=True).strip()
                    result={"commit":deployed,"artifact_sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"count":int(observed)}
                target.call("PUT","/outcomes/"+attempt["id"],{"attempt":attempt["attempt"],"outcome":result})
            if status=="eligible":
                with sqlite3.connect(root/"flow.sqlite") as db:
                    published=db.execute("SELECT 1 FROM published_eligibility WHERE issue=?",(issue,)).fetchone()
                if published:
                    break
            time.sleep(.06)
        assert not relay, "the disposable thread rehearsal did not complete"
        assert state[2]=="eligible" and stopped and (outstanding or automatic) and deployed and continued,state
        expected=["Scoper","Mediator","Scoper","Scoper","Tester","Coder","Reviewer","Coder","Reviewer","Coder","Reviewer","Compile","Repair","Reviewer","Compile"]
        if not patch_only:
            expected.append("Implementer")
        delivery_stages = (["Deploy","Deployer"] if exercise_recovery else []) + ["Deploy"]
        delivery_stages += (["Verify","Deployer"] if exercise_recovery else []) + ["Verify"]
        assert [r["stage"] for r in history]==expected+delivery_stages+["Acceptor","Mediator","Acceptor"]+(["Acceptor"] if patch_only else [])+(["Batcher"] if batching else [])
        if exercise_recovery:
            recovered = [r for r in history if r["stage"] == "Deployer"]
            assert len(recovered) == 2
            for report, attempt in zip(recovered, recovery.values()):
                assert report["report"]["outcome"] == "passed" and not report["awaiting_owner"]
                assert report["exports"][0]["result"]["id"] == attempt["id"]
                reject(403, lambda: member("flow-deployer").call("GET","/invocations/"+attempt["id"]))
        assert len({r["id"] for r in history})==len(history)
        acceptor_mediation = next(i for i in range(1,len(history)) if history[i-1]["stage"] == "Acceptor" and history[i]["stage"] == "Mediator")
        for blocked, mediation in (history[:2], history[acceptor_mediation-1:acceptor_mediation+1]):
            assert blocked["report"]["outcome"] == "blocked"
            assert blocked["awaiting_mediator"] and not blocked["awaiting_owner"]
            assert mediation["stage"] == "Mediator" and mediation["parent"] == blocked["id"]
            reject(409,lambda:owner.call("PUT","/occurrences/"+blocked["id"]+"/continue","Skip mediation."))
        if automatic:
            grants = [g for g in admin.call("GET", "/grants") if g["issued_by"] == "participant:flow-disposable-approver"]
            tools = {"maintenance.deploy.v1"} if patch_only else {"case.publish.v1", "maintenance.deploy.v1"}
            assert {g["tool"] for g in grants} == tools, grants
            assert len(grants) == len(tools) + int(exercise_recovery) and all(g["single_use"] and g["used_by"] for g in grants), grants
            if not patch_only:
                approval = next(g for g in grants if g["tool"] == "case.publish.v1")
                compile_receipt = [r for r in history if r["stage"] == "Compile"][-1]
                assert approval["input"] == {"check": compile_receipt["observed"]["check"], "preflight": compile_receipt["id"]}

        if patch_only:
            publication = build = [r for r in history if r["stage"] == "Compile"][-1]["id"]
            reject(403, lambda: member("flow-native-builder").call("PUT","/jobs/unshared-release",{
                "candidate": publication, "receiver":"ascin.coordination", "job_type":"ascin.build-release.v1"}))
            assert git("rev-parse", "HEAD") == advanced_main
        else:
            implementer = next(step for step in history if step["stage"] == "Implementer")
            assignment = admin.call("GET", "/assignments/" + implementer["id"])
            publish_tool = next(tool for tool in assignment["settings"]["tools"] if tool["id"] == "case.publish.v1")
            assert publish_tool["input_schema"]["properties"]["preflight"]["type"] == "string"
            publication = next(e["id"] for e in implementer["exports"] if e["tool"]=="case.publish.v1")
            build = admin.call("GET","/invocations/"+publication)["result"]["build"]
        admin.call("PUT","/jobs/prepare-release",{"candidate":publication,"receiver":"ascin.coordination",
                  "job_type":"ascin.build-release.v1"})
        checked=invoke(admin,"release-check","prepare-release","coordination.check.v1")
        payload={"check":checked["id"],"build":build,"target":"linux-x86_64","schema_version":33}
        alternate=invoke(admin,"alternate-build","prepare-release","coordination.build.v1")
        try:
            invoke(admin,"wrong-release","prepare-release","release.publish.v1",payload | {"build":alternate["id"]})
        except RuntimeError as error:
            assert "release build must match" in str(error), error
        else:
            raise AssertionError("a different build receipt authorized the release")
        if automatic:
            admin.call("PUT", "/handoffs/"+publication+"/flow-native-builder", {})
            builder = member("flow-native-builder")
            opened = builder.call("PUT","/jobs/scoped-release",{"candidate":publication,
                "receiver":"ascin.coordination","job_type":"ascin.build-release.v1"})
            assert opened["source_commits"]["coordination-source"] == deployed
            check = invoke(builder,"scoped-release-check","scoped-release","coordination.check.v1")
            released = invoke(builder,"same-release","scoped-release","release.publish.v1",
                payload | {"check":check["id"]})["result"]["manifest"]
            builder.call("PUT", "/handoffs/same-release/flow-native-tester", {})
            builder.call("PUT", "/handoffs/same-release/flow-native-deployer", {})
        else:
            released=invoke(admin,"same-release","prepare-release","release.publish.v1",payload)["result"]["manifest"]
        assert released["artifact_sha256"]==artifact and released["build"]==build
        status_call={"tool":"flow.status.v1","job":"feature","input":{"issue":"feature-one"}}
        response=owner.call("PUT","/invocations/final-status",status_call)
        for _ in range(100):
            if response["state"]=="succeeded":break
            time.sleep(.05);response=owner.call("GET","/invocations/final-status")
        assert response["result"]["state"]=="eligible"
        assert response["result"]["role_briefs"]["Reviewer"]=="reviewer.flow.v3"
        # Verify actual provider retrieval, not just a dispatcher unit-test prompt.
        for step in (entry for entry in history if entry["stage"] in ("Tester","Coder","Reviewer")):
            assignment = admin.call("GET", "/assignments/" + step["id"])
            raw = assignment["instructions"]
            inline = json.loads(raw)
            assert set(inline) == {"job","task","context"} and len(raw.encode()) <= 1024, inline
            assert inline["job"] == assignment["job"] and assignment["individual_context"]["stage"] == step["stage"]
            calls = [admin.call("GET", "/invocations/" + call) for call in assignment["calls"]]
            reads = [call for call in calls if call["tool"] == "case.record.read.v1"]
            # Invocation readback exposes the settled result, not the submitted input.
            assert all(call["state"] == "succeeded" for call in reads), reads
            assert any((call["result"].get("section"), call["result"].get("revision"),
                        call["result"].get("occurrence"), call["result"].get("receipt")) ==
                       (inline["context"]["section"], inline["context"]["revision"], step["id"], step["id"])
                       for call in reads), reads
            # Bind public receipts to the separately admitted job/assignment,
            # rather than inferring expected provenance from the read itself.
            pinned_job = admin.call("GET", "/jobs/" + assignment["job"])
            expected = {"assignment":step["id"], "job":assignment["job"], "case":issue,
                        "section":inline["context"]["section"], "revision":inline["context"]["revision"],
                        "occurrence":step["id"], "receipt":step["id"], "writer":"core:assignment-context",
                        "source_pin":json.dumps(pinned_job["source_commits"], separators=(",", ":"))}
            context_reads = [call for call in reads if call["result"].get("section") == expected["section"]]
            assert context_reads, "the provider did not retrieve its admitted pinned context"
            for call in context_reads:
                assert call["id"] in assignment["calls"]
                verify_context_read(call, {**expected, "invocation":call["id"]})
            assert not any(call["tool"] == "receipt.inspect.v1" and
                           (call.get("result") or {}).get("id") == step["id"] for call in calls), calls
            print(json.dumps({"individual_handoff":{"stage":step["stage"],"initial_bytes":len(raw.encode()),
                "retrieved_bytes":sum(len(json.dumps(call["result"],ensure_ascii=False).encode()) for call in reads),
                "reads":len(reads)}}),flush=True)
        for step in (step for step in history if step["stage"] == "Reviewer"):
            settings=admin.call("GET","/assignments/"+step["id"])["settings"]
            assert settings["id"]=="reviewer.flow.v1" and settings["brief_revision"]=="reviewer.flow.v3"
            assert "exactly the keys in review_approval.fields" in settings["handoff"]
        assert response["result"]["production_batches"]==[]
        if batching:
            placement=response["result"]["production_waiting"]["placement"]
            assert placement["revision"]==1
            job=admin.call("GET","/jobs/"+placement["job"])
            assert job["job_type"]=="ascin_maintenance_batch"
            batch=admin.call("GET","/batch-jobs/"+placement["job"])
            assert batch["attempt"] is None and batch["issues"]==["feature-one"]
            reject(403,lambda:owner.call("GET","/batch-jobs/"+placement["job"]))
            replay=flow_client.call("PUT","/batch-placements/feature-one",{})
            assert replay["batch"]==placement["job"] and replay["revision"]==1
        sources=response["result"]["case_sources"]
        assert sources["mediator_addenda"]==[
            {"occurrence":step["id"],"receipt":step["report_id"],"decision":step["report"]["detail"]}
            for step in history if step["stage"] == "Mediator"]
        assert [item["decision"] for item in sources["owner_decisions"]]==[
            "The expected count is two.","Continue after two failed reviews."]+(["Use the settled verification receipt."] if patch_only else [])
        assert {entry["stage"] for entry in sources["evidence"] if entry["tool"]=="artifact.put.v1"}=={"Tester","Coder","Repair"}
        if batching:
            production_key=secrets.token_hex(32)
            admin.call("PUT","/connectors/fixture-production/1",{"endpoint":"https://fixture-production.invalid",
                 "credential_ref":"fixture_production","expected_site":"fixture-production"})
            admin.call("PUT","/receivers/fixture-production/credential",{
                "token_sha256":hashlib.sha256(production_key.encode()).hexdigest()})
            production=Client(url+"/receivers/fixture-production",production_key)
            production.call("PUT","/connectors/1/health",{"connected":True,"reported_site":"fixture-production"})
            admin.call("PUT","/connectors/fixture-production/1/select",{})
            heartbeats.enter_context(receiver_heartbeat(production,"fixture-production"))
            os.environ["ASCIN_TOKEN"]=token
            enroll_native_delivery(url,keys,"target","fixture-production")
            del os.environ["ASCIN_TOKEN"]
            if repair_transport:
                (repo/"counter.py").write_text("def count():\n    return 4\n" + "# retained context\n" * 12000)
                git("add", "counter.py")
                git("-c","user.name=Fixture","-c","user.email=f@example.invalid","commit","-qm","canonical conflict")
            canonical=git("rev-parse","HEAD")
            git("update-ref","refs/ascin/pins/"+canonical,canonical)
            trigger={"issues":["feature-one"],"batch_job":placement["job"],"revision":placement["revision"],
                     "expected_main":canonical,"expected_generation":1,
                     "definition":definition_digest(batch_definitions()[1 if legacy_batch else 0])}
            admitted = admin.call("PUT","/production-batches/attempt-one",trigger)
            assert admitted["stage"] == "queued"
            assert admitted["request"].get("workflow_version") == (None if legacy_batch else 4)
            deadline=time.monotonic()+(90 if repair_transport else 30)
            remote=root/"bare-remote"
            remote.mkdir()
            subprocess.run(["git","init","--bare","-q",remote],check=True)
            git("push",str(remote),canonical+":refs/heads/main")
            publisher=object.__new__(BatchTargets)
            publisher.git=CanonicalGit(repo,str(remote))
            publisher.host=root/"production"
            publisher.policy={"production_probes":{"feature-one":[{"method":"GET","path":"/counter","field":["count"],"equals":2}]}}
            main_selection={"generation":1,"commit":base,"deployment":"baseline",
                            "artifact_sha256":"a"*64,"schema_version":35}
            publisher.current=lambda *_:(None,main_selection)
            if repair_transport:
                from native_receiver import NativeTargets
                publisher.core = admin
                publisher.coordinator = root/"composition-coordinator"
                binary = publisher.coordinator/"artifacts"/("a"*64)
                binary.parent.mkdir(parents=True)
                binary.symlink_to(HUB)
                (publisher.coordinator/"journal.json").write_text(json.dumps({
                    "pending":None,"selected":{"artifact_sha256":"a"*64}}))
                publisher.ledger = root/"composition-ledger"
                publisher.native = object.__new__(NativeTargets)
                publisher.native.core = admin
                failed_composition = None
            observed=[]
            selected=None
            verify_failure=None
            def settle(target,work,result):
                target.call("PUT","/outcomes/"+work["id"],{"attempt":work["attempt"],"outcome":
                    {"batch":"attempt-one",**result}})
            while time.monotonic()<deadline:
                work=production.call("POST","/claim")
                if work:
                    args=work["input"]
                    verb=work["tool"]
                    if verb=="maintenance.batch-generation.v1" and args["phase"]=="generation":
                        assert args["expected_main"]==canonical
                        observed.append("generation")
                        settle(production,work,{"main":canonical,"selected":main_selection})
                    elif verb=="maintenance.batch-generation.v1" and args["phase"]=="publication-readiness":
                        observed.append("publication-readiness")
                        verified=admin.call("GET","/production-batches/attempt-one")["proof"]["verify"]
                        settle(production,work,{"main":canonical,"selected":main_selection,
                            "member_checks":{"feature-one":{"passed":True}},
                            "probe_policy_sha256":definition_digest(publisher.policy["production_probes"]),
                            "artifact_sha256":digest_value,"disposable_verification":verified["id"]})
                    elif verb=="maintenance.batch-publish.v1":
                        observed.append("publish")
                        assert publisher.git.head()==canonical
                        delivery=admin.call("GET","/production-batches/attempt-one")
                        assert delivery["proof"]["accept_combined"]["outcome"]["outcome"]=="passed"
                        settle(production,work,publisher.publish(work["id"],args,delivery))
                    elif verb=="maintenance.batch-promote.v1":
                        observed.append("promote")
                        assert publisher.git.head()==candidate==args["source"] and args["git_publication"]
                        binary=root/"core/artifacts"/digest_value
                        assert hashlib.sha256(binary.read_bytes()).hexdigest()==args["artifact_sha256"]
                        assert subprocess.check_output([binary],text=True).strip()=="2"
                        selected={"generation":2,"commit":candidate,"artifact_sha256":digest_value,
                                  "deployment":work["id"],"release":release_record["release_id"]}
                        settle(production,work,{"selected":selected})
                    elif verb=="maintenance.batch-runtime.v1":
                        observed.append("production-runtime")
                        assert args["side"]=="production" and args["selection"]==selected
                        assert args["component"]==component
                        settle(production,work,{"selection":selected,"component":component})
                    elif verb=="maintenance.batch-generation.v1" and args["phase"]=="observe":
                        observed.append("observe")
                        assert selected
                        settle(production,work,{"selected":selected,"member_checks":{"feature-one":{"passed":True,
                            "observations":[{"path":"/counter","observed":2}]}}})
                    elif verb=="maintenance.batch-clean.v1":
                        observed.append("clean")
                        settle(production,work,{"artifact_sha256":digest_value,"state":"removed"})
                    else:
                        raise AssertionError(work)
                work=target.call("POST","/claim")
                if work:
                    args=work["input"]
                    if work["tool"]=="maintenance.batch-baselines.v1":
                        observed.append("migration-baselines")
                        settle(target,work,{"commit":candidate,"disposable":main_selection,"production":main_selection})
                    elif work["tool"]=="maintenance.batch-readiness.v1":
                        observed.append("disposable-readiness")
                        proof=admin.call("GET","/production-batches/attempt-one")["proof"]
                        settle(target,work,{"commit":candidate,"membership_sha256":args["membership_sha256"],
                            "combined_recipe":proof["plan_checks"]["recipe"]})
                    elif work["tool"]=="maintenance.batch-prepare.v1":
                        if repair_transport:
                            delivery = admin.call("GET","/production-batches/attempt-one")
                            verify_repair_transport(admin,root,delivery,candidate,failed_composition)
                            print("Verified actual Flow/Core repair, denied read, Mediator recovery and independent review.")
                            return
                        observed.append("prepare")
                        if not legacy_batch:
                            proof=admin.call("GET","/production-batches/attempt-one")["proof"]
                            assert proof["review"]["outcome"]["outcome"]=="passed"
                        job="fixture-combined-build"
                        pin=admin.call("PUT","/jobs/"+job,{"job_type":"ascin_maintenance_batch",
                                      "candidate":composition_receipt,"receiver":"ascin.coordination"})
                        assert pin["source_commits"]["coordination-source"]==candidate
                        check=invoke(admin,"combined-check",job,"coordination.check.v1")
                        approved = args["members"][0].get("source_regressions")
                        reruns = None if approved is None else [
                            {**item, "rerun":invoke(admin, "combined-regression-"+str(number),
                                job,"case.check.v1",{"regression":item["regression"]})["id"]}
                            for number,item in enumerate(approved)
                        ]
                        build=invoke(admin,"combined-build",job,"coordination.build.v1")
                        digest_value=build["artifact_sha256"]
                        release_inputs={"check":check["id"],"build":build["id"],"target":"linux-x86_64","schema_version":35}
                        component = {"sha256":"c"*64,"source":candidate}
                        if not legacy_batch:
                            release_inputs["components"]={"flow":component}
                        release_record=invoke(admin,"combined-release",job,
                            "release.publish.v1" if legacy_batch else "release.publish.v2",release_inputs)["result"]
                        disposable_selection = {"generation":2,"commit":candidate,"deployment":work["id"],
                            "artifact_sha256":digest_value,"release":release_record["release_id"]}
                        settle(target,work,{"commit":candidate,"artifact_sha256":digest_value,"membership_sha256":args["membership_sha256"],
                            "selected":disposable_selection,**({} if legacy_batch else {"component":component})})
                    elif work["tool"]=="maintenance.batch-runtime.v1":
                        observed.append("disposable-runtime")
                        assert args["side"]=="disposable" and args["selection"]==disposable_selection
                        assert args["component"]==component
                        settle(target,work,{"selection":disposable_selection,"component":component})
                    elif work["tool"]=="maintenance.batch-verify.v1":
                        if not legacy_batch and verify_failure is None:
                            verify_failure=work["id"]
                            observed.append("verify-attempt")
                            settle(target,work,{"error":"fixture verification endpoint was temporarily unavailable"})
                            continue
                        if not legacy_batch:
                            assert work["id"] != verify_failure
                            proof=admin.call("GET","/production-batches/attempt-one")["proof"]
                            assert args["deployment"]==proof["prepare"]["id"]
                            assert proof["disposable_failures"][verify_failure]["state"]=="failed"
                        observed.append("verify")
                        assert publisher.git.head()==canonical
                        assert args["artifact_sha256"]==digest_value
                        settle(target,work,{"commit":candidate,"artifact_sha256":digest_value,
                            "membership_sha256":args["membership_sha256"],"verified":True,"deployment":args["deployment"],
                            "release":{k:release_record[k] for k in ("release_id","manifest_sha256")},
                            "install_proof":{"artifact_sha256":digest_value},
                            "member_results":{"feature-one":{"passed":True,"regression":"combined-check",
                                **({"source_regressions":reruns} if reruns is not None else {})}},
                            **({} if legacy_batch else {"flow_runtime":{"component":component["sha256"],
                                "source":candidate,"passed":True}})})
                    else:
                        assert work["tool"]==("maintenance.batch-compose.v1" if legacy_batch else "maintenance.batch-compose.v2")
                        assert args["main"]==canonical
                        observed.append("compose")
                        composition_receipt=work["id"]
                        if repair_transport:
                            if failed_composition is None:
                                failed_composition = work["id"]
                                settle(target,work,{"error":"composition source read temporarily unavailable; retry exact pinned source after recovery"})
                                reject(403, lambda: flow_client.call("PUT", "/occurrences/not-a-mediator", {
                                    "issue":failed_composition,"definition":trigger["definition"],
                                    "role":"batch-implementer.flow.v2","worker":"flow-batch-implementer-v2",
                                    "instructions":"Do not broaden failed receipt authority.","evidence":[]}))
                                continue
                            current_batch = admin.call("GET","/production-batches/attempt-one")
                            composed = publisher.compose(work["id"],args,current_batch)
                            if composed["kind"] == "complete":
                                candidate = composed["commit"]
                            settle(target,work,composed)
                            continue
                        delta=args["members"][0]["publication"]
                        composition={"head":canonical,"serving":base,"members":[[delta["base"],delta["commit"]]]}
                        if not legacy_batch:
                            composition["repairs"] = args["repairs"]
                        output=subprocess.check_output([HUB,"compose-batch-source",repo,root/"batch.index"],text=True,
                            input=json.dumps(composition)).strip()
                        candidate=output if legacy_batch else json.loads(output)["commit"]
                        settle(target,work,{"main":canonical,"commit":candidate,"membership_sha256":args["membership_sha256"]})
                delivery=admin.call("GET","/production-batches/attempt-one")
                if repair_transport and delivery["stage"] == "rejected":
                    raise AssertionError((delivery["stage"],delivery.get("detail"),delivery["proof"].get("repair")))
                if delivery["stage"]=="accepted":
                    break
                time.sleep(.06)
            expected=["generation","compose"]
            if not legacy_batch:
                expected.extend(("migration-baselines", "disposable-readiness"))
            expected.append("prepare")
            if not legacy_batch:
                expected.extend(("disposable-runtime","verify-attempt"))
            expected.append("verify")
            if not legacy_batch:
                expected.append("publication-readiness")
            expected.extend(("publish","promote"))
            if not legacy_batch:
                expected.append("production-runtime")
            expected.extend(("observe","clean"))
            assert observed==expected,(observed,delivery)
            decisions=["implementer","migrator","accept_combined"]
            if not legacy_batch:
                decisions.extend(("plan_checks","review","test_deployer"))
            for decision in decisions:
                assert delivery["proof"][decision]["outcome"]["outcome"]=="passed"
            assert delivery["proof"]["source"]==candidate
            assert delivery["proof"]["acceptances"]["feature-one"]["report"]["outcome"]=="passed"
            assert delivery["proof"]["cleanup"]["state"]=="succeeded"
            attachments=admin.call("GET","/jobs/"+placement["job"]+"/release-manifests")
            assert attachments[0]["manifest_sha256"]==release_record["manifest_sha256"]
            print("Verified the Core and Flow batch lifecycle against isolated operation receipts and a bare Git main.")
            if not legacy_batch:
                flow.terminate()
                flow.wait(10)
                flow = None
                exercise_managed_followups(admin,flow_client,owner,root/"core"/"coordination.sqlite",placement["job"])

        security.call("DELETE","/grants/permit-start")
        reject(403,lambda:owner.call("PUT","/invocations/fresh",start))
        print(json.dumps({"issue":issue,"definition":history[0]["definition"],"stages":[r["stage"] for r in history],
              "published":deployed,"serving_count":2,"state":"eligible"}),flush=True)
    finally:
        heartbeats.close()
        if relay:
            relay.posts.close()
        if flow:
            flow.terminate();flow.wait(10)
        core.terminate();core.wait(10)


if __name__=="__main__":
    (PROJECT/".ascin/scratch").mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=PROJECT/".ascin/scratch",prefix="flow-") as temp:
        legacy_batch = "--legacy-batch-delivery" in sys.argv
        batching = legacy_batch or "--batch-delivery" in sys.argv or "--repair-transport" in sys.argv
        patch_only = batching or "--patch-only" in sys.argv or "--busy-mediator" in sys.argv
        exercise(Path(temp), automatic=patch_only or "--automatic-disposable" in sys.argv,
                 patch_only=patch_only,batching=batching,legacy_batch=legacy_batch,
                 unexpected_halt="--unexpected-halt" in sys.argv, archived_lane="--archived-lane" in sys.argv,
                 headless="--headless" in sys.argv or "--locked-continuation" in sys.argv,
                 disconnect_worker="--headless-disconnect" in sys.argv,
                 lost_start="--lost-turn-start" in sys.argv,busy_writer="--busy-mediator" in sys.argv,
                 locked_continuation="--locked-continuation" in sys.argv,
                 repair_transport="--repair-transport" in sys.argv)
