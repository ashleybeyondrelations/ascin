"""Guarded publication and native batch handoff checks using an isolated Git remote."""
import hashlib
import json
import sqlite3
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from git_pin import HUB, PROJECT

sys.path.insert(0, str(PROJECT/"flow"))
from native_batch import BatchTargets, CanonicalGit, write_once
from git_publication import PublicationPending


def git(repo, *args):
    return subprocess.check_output(["git","-C",repo,*args],text=True,stderr=subprocess.DEVNULL).strip()


class BatchNative(unittest.TestCase):
    def test_batch_guest_reuses_one_lease_and_rejects_a_replaced_instance(self):
        from fresh_disposable import Pool

        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            runtime = object.__new__(BatchTargets)
            runtime.ledger, runtime.host, runtime.coordinator = folder/"ledger", folder/"shared", folder/"source"
            runtime.native = Mock()
            runtime.current = Mock(side_effect=AssertionError("used the shared target"))
            runtime.program_policy = Mock(return_value=None)
            pool = Mock(spec=Pool)
            pool.vm_config, pool.container_config, pool.repository = {}, None, runtime.coordinator
            pool.vm_config["image_sha256"] = "a"*64
            pool.key = folder/"disposable.key"
            subprocess.run(["openssl","genpkey","-algorithm","Ed25519","-out",pool.key], check=True)
            runtime.native.disposable.pool = pool
            guest = pool.vm.return_value
            host = folder/"case-batch"
            pool.reserve.return_value = host
            source, launcher, membership = "b"*40, "c"*64, "d"*64
            package = runtime.host/"launchers"/launcher
            write_once(runtime.host/"launcher-selection.json", {"pending":None,"default":launcher})
            write_once(package/"launcher.json", {"coordinator_schemas":[42]})
            (package/"archive.sha256").write_text(launcher)
            stage = {"publication":"batch-release","artifact_sha256":hashlib.sha256(b"binary").hexdigest(),
                     "release_evidence_sha256":hashlib.sha256(b"release").hexdigest(),
                     "schema_version":42,"manifest_sha256":"e"*64}
            for directory, name, data in (
                ("artifacts",stage["artifact_sha256"],b"binary"),
                ("releases",stage["release_evidence_sha256"]+".json",b"release"),
            ):
                (runtime.coordinator/directory).mkdir(parents=True)
                (runtime.coordinator/directory/name).write_bytes(data)
            batch = {"id":"test-batch","proof":{"compose":{"id":"compose"}}}
            plan = {"source":source,"artifact_sha256":stage["artifact_sha256"],"membership_sha256":membership,
                    "targets":{"disposable":{"stage":stage}}}
            identity = {"image_sha256":"a"*64,"instance":"original"}
            guest.verify_instance.return_value = identity
            guest.initialize.return_value = "f"*64
            guest.rpc.side_effect = lambda operation, *_: (
                {"sha256":"a"*64,"source":source} if operation=="batch-stage" else
                {"release":stage["publication"], "commit":source, "artifact_sha256":stage["artifact_sha256"],
                 "deployment":"prepare","generation":1,"dataset_id":"fresh","schema_version":42,
                 "manifest_sha256":stage["manifest_sha256"],"target_hub":"scoped-dataset"})
            selected = runtime.install_guest("prepare",batch,plan,pool)
            self.assertEqual(selected["disposable_vm"],identity)
            self.assertEqual(selected["target_hub"],"scoped-dataset")
            self.assertEqual(selected["composition"],"compose")
            self.assertEqual(selected["membership_sha256"],membership)
            self.assertEqual(runtime.installed_target(batch,selected,"prepare"),(guest,selected))
            pool.reserve.assert_called_with("test-batch","compose",expected_slot=host.name,purpose="batch")

            next_stage = {**stage,"publication":"utility-return-release"}
            replan = {**plan,"targets":{"disposable":{"stage":next_stage}}}
            self.assertEqual(runtime.install_guest("utility-return",batch,replan,pool),selected)
            self.assertEqual(guest.activate.call_args_list[0],guest.activate.call_args_list[1])
            guest.verify_instance.return_value = {**identity,"instance":"replacement"}
            with self.assertRaisesRegex(ValueError,"different disposable guest"):
                runtime.installed_target(batch,selected,"prepare")
            runtime.native.disposable.pool = None
            with self.assertRaisesRegex(ValueError,"original batch disposable pool"):
                runtime.installed_target(batch,selected,"prepare")

            runtime.native.disposable.pool = pool
            pool.reservations.return_value = [{"purpose":"batch","issue":batch["id"],"publication":"compose"},
                                               {"issue":"other","publication":"case-build"}]
            runtime.core = Mock()
            runtime.core.call.return_value = {"stage":"acceptance-testing"}
            runtime.reclaim_guests()
            pool.release.assert_not_called()
            runtime.core.call.return_value = {"stage":"rejected","proof":{
                "cancelled_preparation":{"held":True,"invocation":"prepare"}}}
            runtime.reclaim_guests()
            pool.release.assert_not_called()
            runtime.core.call.return_value = {"stage":"rejected"}
            runtime.reclaim_guests()
            pool.release.assert_called_once_with("test-batch","compose")
            pool.release.reset_mock()
            runtime.core.call.return_value = {"stage":"publication-readiness","proof":{
                "accept_combined":{"outcome":{"outcome":"passed"}}}}
            runtime.reclaim_guests()
            pool.release.assert_called_once_with("test-batch","compose")

    def test_cancelled_shared_preparation_observes_original_switch_without_install(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = object.__new__(BatchTargets)
            runtime.ledger = runtime.host = Path(directory)
            runtime.config = {"host_id":"disposable"}
            runtime.install = Mock(side_effect=AssertionError("must not install again"))
            source, artifact = "a"*40, "b"*64
            baseline = {"release":"baseline","commit":"c"*40,"artifact_sha256":"d"*64,
                        "generation":4,"deployment":"baseline-op","dataset_id":"data","schema_version":35}
            selected = {**baseline,"release":"candidate","commit":source,"artifact_sha256":artifact,
                        "generation":5,"deployment":"prepare"}
            batch = {"id":"test-batch","proof":{"source":source}}
            hold = {"held":True,"invocation":"prepare","operation":{
                "id":"prepare","state":"failed","detail":"lost acknowledgement"}}
            write_once(runtime.plan_path(batch), {"source":source,"artifact_sha256":artifact,
                "targets":{"disposable":{"stage":{"publication":"candidate"},"baseline":baseline}}})
            journal = runtime.host/"journal.json"
            transaction = runtime.transaction("prepare")
            switched = {"phase":"confirmed","target":{"release_id":"candidate"}}
            journal.write_text(json.dumps({"pending":None,"selected":switched["target"],
                                           "transactions":{transaction:switched}}))
            runtime.current = Mock(return_value=(None,selected))
            result = runtime.observe_cancelled_preparation({"source":source},batch,hold)
            self.assertEqual(result["resolution"],"installed")
            self.assertEqual(result["original"],"prepare")
            self.assertEqual(result["target"]["selected"],selected)
            hold["operation"] = {"id":"prepare","state":"succeeded","result":{"selected":selected}}
            self.assertEqual(runtime.observe_cancelled_preparation({"source":source},batch,hold),result)
            hold["operation"] = {"id":"prepare","state":"failed"}
            journal.write_text(json.dumps({"pending":transaction,"selected":switched["target"],
                                           "transactions":{transaction:switched}}))
            with self.assertRaises(TimeoutError):
                runtime.observe_cancelled_preparation({"source":source},batch,hold)
            journal.write_text(json.dumps({"pending":None,"selected":{},"transactions":{}}))
            runtime.current.return_value = (None,baseline)
            self.assertEqual(runtime.observe_cancelled_preparation({"source":source},batch,hold)["resolution"],
                             "unchanged")
            runtime.install.assert_not_called()

    def test_batch_status_observation_uses_only_the_started_fixture(self):
        from scenario_flow import Fixture
        with tempfile.TemporaryDirectory() as folder:
            fixture = object.__new__(Fixture)
            fixture.issue = "fixture-one"
            fixture.job = "fixture-monitor"
            fixture.state = Path(folder)
            (fixture.state/"fixture-one.json").write_text("{}")
            fixture.request = {"arguments":{"as":"observer"},"request_id":"test-observation"}
            fixture.status = Mock(return_value=({"production_waiting":{"placement":{"job":"batch-one"}}},"source"))
            fixture.owner = Mock(url="http://127.0.0.1:5000")
            control = Mock(url=fixture.owner.url)
            control.call.return_value = {"job":"batch-one","issues":["fixture-one"]}
            result = {"kind":"batch","job":"batch-one","members":["fixture-one"],"revision":1}
            with patch("scenario_flow.operation_receipt", return_value={"id":"status","state":"succeeded",
                                                                      "result":result}) as invoke:
                self.assertEqual(fixture.batch_status(control),({"status":result},["source","status"]))
                invoke.assert_called_once_with(control,"test-observation","fixture-monitor","flow.status.v1",
                                               {"issue":"batch-one"}, failure=None)
                fixture.request["arguments"] = {"as":"unrelated"}
                invoke.return_value = {"id":"denied","state":"failed","detail":"issue outside caller job"}
                self.assertEqual(fixture.batch_status(control)[0]["status"],{"error":"issue outside caller job"})
                self.assertIs(invoke.call_args.args[0],fixture.owner)
                self.assertEqual(invoke.call_args.kwargs["failure"],"issue outside caller job")
                control.call.return_value["issues"].append("another-case")
                with self.assertRaisesRegex(ValueError,"this fixture alone"):
                    fixture.batch_status(control)
                fixture.request["arguments"]["batch"] = "other-batch"
                with self.assertRaisesRegex(ValueError,"current fixture's placement"):
                    fixture.batch_status(control)

    def test_case_program_uses_registered_rehearsal_without_a_utility_child(self):
        from ascin_flow import digest
        import utility_runtime
        utility_runtime.root()
        from ascin_rehearsal import operations
        from acceptance_program import validate_requirements
        requirements = [{"operation":"rehearsal"}]
        policy = {"hub":"controller", "identities":{}}
        with self.assertRaises(ValueError):
            validate_requirements(requirements, policy, {}, {})
        self.assertEqual(validate_requirements(requirements, policy, {}, {}, rehearsal=True), requirements)
        source = """import json,sys
json.loads(sys.stdin.readline())
print(json.dumps({'id':'scenario','operation':'rehearsal','program':'print(123)','arguments':{}}),flush=True)
result=json.loads(sys.stdin.readline())
assert result['passed'] is True
print(json.dumps({'assertions':[{'id':'behavior','passed':True,'evidence':['scenario']}]}),flush=True)
"""
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            runtime = object.__new__(BatchTargets)
            runtime.core = Mock()
            runtime.core.call.side_effect = lambda method, path, *body: ([{"id":"case.rehearse.v1"}] if path == "/tools" else {})
            runtime.open = Mock()
            runtime.native = Mock()
            runtime.native.read_probe_artifact.return_value = source.encode()
            runtime.guest_pool = Mock(return_value=Mock())
            runtime.program_policy = Mock(return_value=policy)
            selected = {"fresh_target":"case-test", "target_hub":"guest", "artifact_sha256":"a"*64}
            guest = Mock()
            guest.call.return_value = {"hub":"guest"}
            guest.rpc.side_effect = lambda operation, *args: {} if operation == "batch-program-ready" else self.fail(operation)
            runtime.installed_target = Mock(return_value=(guest, selected))
            plan = {"build":"retained-combined-build", "source":"b"*40,
                    "program_policy_sha256":digest(policy), "recipes":{"members":{
                        "member":{"program_requirements":requirements}}}}
            path = root/"plan.json"
            write_once(path, plan)
            runtime.plan_path = Mock(return_value=path)
            batch = {"id":"batch", "members":[{"issue":"member", "batch_acceptance":{
                "plan":{"assertions":["behavior"]}}}], "proof":{
                "verify":{"id":"verified", "result":{"deferred_programs":["member"]}},
                "prepare":{"id":"prepared", "result":{"selected":selected}}}}
            with patch.object(operations, "rehearse", return_value={"receipt":"registered-rehearsal", "passed":True}) as execute:
                result = runtime.test_program("run", {"member":"member", "verification":"verified", "recipe":{}}, batch)
            self.assertTrue(result["passed"])
            self.assertEqual(execute.call_args.args[1], "retained-combined-build")
            self.assertEqual(execute.call_args.kwargs["source"], "b"*40)
            self.assertTrue(execute.call_args.kwargs["job"].startswith("batch-program-"))
            records = [call for call in runtime.core.call.call_args_list if "/messages/" in call.args[1]]
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0].args[2]["body"]["criterion"], "behavior")
            self.assertEqual(guest.rpc.call_args.args[2], [])

    def test_program_requirements_check_enrollment_and_broker_scope(self):
        from acceptance_program import FixtureBroker, validate_requirements
        from installed_checks import HandoffError, program_requirements
        declaration = {"operation":"request", "identity":"reader", "method":"GET", "path":"/hub"}
        policy = {"identities":{"reader":{"routes":[{"method":"GET", "path":"/hub"}]}}}
        self.assertEqual(validate_requirements([declaration], policy, {}, {}), [declaration])
        for change in ({"path":"/missing"}, {"identity":"admin"}, {"method":"PUT"}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "Program readiness:"):
                validate_requirements([{**declaration, **change}], policy, {}, {})
        for declaration in ({"operation":"restart"}, {"operation":"fixture","action":"start-flow"},
                            {"operation":"action","action":"observe"}, {"operation":"utility","tool":"utility.compare"}):
            with self.assertRaisesRegex(ValueError, "Program readiness:"):
                validate_requirements([declaration], policy, {}, {})
        with self.assertRaises(HandoffError):
            program_requirements([{"operation":"request", "identity":"reader", "method":"GET", "path":"/.*"}])
        broker = FixtureBroker(None, policy, {}, Path("/unused"), None, requirements=[])
        with self.assertRaisesRegex(ValueError, "declared program requirements"):
            broker.execute("test", {"id":"read", "operation":"request", "identity":"reader", "method":"GET", "path":"/hub"})

    def test_tester_requirements_survive_saved_program_reuse(self):
        from installed_checks import tester_program_requirements, HandoffError
        saved = [{"operation":"restart"}]
        self.assertEqual(tester_program_requirements({"report":{"detail":"passed"}}, saved), saved)
        self.assertEqual(tester_program_requirements({"report":{"detail":json.dumps({
            "program_requirements":[{"operation":"action","action":"observe"}]})}}),
            [{"operation":"action","action":"observe"}])
        with self.assertRaises(HandoffError):
            tester_program_requirements({"report":{"detail":json.dumps({"program_requirements":"all"})}})

    def test_one_program_runner_uses_different_recipes_and_reconciles_replay(self):
        from acceptance_program import run

        for assertion, operations in (("denied",[("wrong-user",403)]),("one-notice",[("before",1),("after",1)])):
            with self.subTest(assertion=assertion), tempfile.TemporaryDirectory() as directory:
                program = (
                    "import json,sys\n"
                    "binding=json.loads(sys.stdin.readline())\n"
                    "assert binding['binding']['release']=='disposable'\n"
                    f"operations={operations!r}\n"
                    "for name,expected in operations:\n"
                    " print(json.dumps({'id':name,'operation':'fixture'}))\n"
                    " assert json.loads(sys.stdin.readline())['value']==expected\n"
                    f"print(json.dumps({{'assertions':[{{'id':{assertion!r},'passed':True,"
                    "'evidence':[name for name,_ in operations]}]}))\n"
                )
                recorded = []
                def execute(invocation, request):
                    recorded.append(invocation)
                    return {"value":dict(operations)[request["id"]]}
                for _ in range(2):
                    results = run(program,{"release":"disposable"},[assertion],execute=execute,
                                  retain=write_once,directory=Path(directory))
                    self.assertEqual(results[0]["id"],assertion)
                    self.assertEqual(len(results[0]["receipts"]),len(operations))
                self.assertEqual(len(recorded),len(operations))

    def test_program_declares_an_enrolled_route_for_runtime_fixture_ids(self):
        from acceptance_program import require_operation, validate_requirements

        policy = {"identities":{"other":{"routes":[
            {"name":"read-gate","method":"GET","path":"/occurrences/[A-Za-z0-9-]+"},
            {"name":"read-job","method":"GET","path":"/jobs/[A-Za-z0-9-]+"},
        ]}}}
        declaration = {"operation":"request","identity":"other","method":"GET","route":"read-gate"}
        requirements = validate_requirements([declaration],policy,{}, {})
        matching = {"operation":"request","identity":"other","method":"GET","path":"/occurrences/generated-id"}
        require_operation(requirements,matching,policy)
        with self.assertRaisesRegex(ValueError, "outside the declared"):
            require_operation(requirements,{**matching,"path":"/jobs/unrelated"},policy)
        with self.assertRaisesRegex(ValueError, "outside enrolled"):
            validate_requirements([{**declaration,"route":"arbitrary-pattern"}],policy,{}, {})

    def test_program_reuses_completed_writes_and_holds_unknown_write_outcomes(self):
        from acceptance_program import run, UncertainWrite

        source = """import json, sys
json.loads(sys.stdin.readline())
print(json.dumps({"id":"make-fixture","operation":"request","identity":"tester","method":"PUT","path":"/fixtures/new"}))
assert json.loads(sys.stdin.readline())["status"] == 200
print(json.dumps({"assertions":[{"id":"created","passed":True,"evidence":["make-fixture"]}]}))
"""
        for lost_reply in (False, True):
            with self.subTest(lost_reply=lost_reply), tempfile.TemporaryDirectory() as folder:
                directory = Path(folder)
                calls = []
                def execute(ident, request):
                    calls.append((ident, request))
                    if lost_reply:
                        raise TimeoutError("lost write reply")
                    return {"status":200}
                def rehearse():
                    return run(source, {"target":{"generation":1}}, ["created"],
                               execute=execute, retain=write_once, directory=directory)
                if lost_reply:
                    with self.assertRaisesRegex(UncertainWrite, "needs reconciliation"):
                        rehearse()
                    with self.assertRaisesRegex(UncertainWrite, "needs reconciliation"):
                        rehearse()
                else:
                    self.assertEqual(rehearse(), rehearse())
                self.assertEqual(len(calls), 1)

    def test_program_only_classifies_a_temporary_read_as_replayable(self):
        from acceptance_program import FixtureBroker, RetryableRead
        from urllib.error import HTTPError

        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            credential = directory / "test-key"
            credential.write_text("test-only")
            policy = {"identities":{"tester":{"credential_file":str(credential),"routes":[
                {"method":"GET","path":"/fixture"}, {"method":"PUT","path":"/fixture"},
            ]}}}
            broker = FixtureBroker(Mock(), policy, {}, directory, write_once)
            failure = HTTPError("/fixture", 503, "Unavailable", {}, None)
            with patch("acceptance_program.Client") as client:
                client.return_value.call.side_effect = failure
                request = {"operation":"request","identity":"tester","method":"GET","path":"/fixture"}
                with self.assertRaises(RetryableRead):
                    broker.execute("read", request)
                with self.assertRaises(TimeoutError):
                    broker.execute("write", {**request,"method":"PUT"})

    def test_deferred_program_uses_reviewed_utility_and_carries_both_observations(self):
        from acceptance_program import FixtureBroker, run, use_utility
        from batch_scenario import checked_action

        tool = "utility.match-observation.v1"
        implementation = {"tool":tool, "activation":"evidence", "revision":"approved", "commit":"b"*40}
        utilities = {tool:{
            "inputs":["left","right"], "required":["left","right"], "fields":["matches"],
            "implementation":implementation,
        }}
        source = """
import json
import sys

def call(message):
    print(json.dumps(message))
    return json.loads(sys.stdin.readline())

json.loads(sys.stdin.readline())
for name in ("left", "right"):
    call({"id":name, "operation":"action", "action":"observe", "arguments":{}})
result = call({"id":"compare", "operation":"utility", "tool":"utility.match-observation.v1", "arguments":{
    "left":{"from":"left","field":"revision"}, "right":{"from":"right","field":"revision"}
}})
assert result["fields"]["matches"] is True
print(json.dumps({"assertions":[{"id":"receipts-agree","passed":True,"evidence":["compare"]}]}))
"""
        registry = Mock()

        def core(method, path, body):
            if path.startswith("/jobs/"):
                return {}
            self.assertEqual(body["input"], {"left":10,"right":10})
            self.assertEqual(body["expected_tool_revision"], "approved")
            return {"id":path.rsplit("/",1)[1], "tool":tool, "job":{"id":body["job"]},
                    "state":"succeeded", "implementation":{"revision":"approved","commit":"b"*40},
                    "result":{"matches":True}}

        registry.call.side_effect = core
        binding = {"target":{"generation":1},"issue":"member","recipe":"reviewed-recipe"}
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            fixture = target/"observe"
            fixture.write_text("#!/usr/bin/python3\nimport json, sys\nresult = json.load(sys.stdin)\n"
                "print(json.dumps({'request_id':result['request_id'], 'fields':{'revision':10},"
                "'receipts':['test-receipt']}))\n")
            fixture.chmod(0o700)
            policy = {"observe":{"program":str(fixture),"inputs":[],"fields":["revision"],
                                 "receipt_tools":["flow.status.v1"]}}
            api = Mock()
            api.call.return_value = {"id":"test-receipt","tool":"flow.status.v1","state":"succeeded"}
            broker = FixtureBroker(api,{},binding,target,write_once,
                                   actions={"observe":checked_action(policy,"observe")})
            with self.assertRaisesRegex(ValueError, "outside the reviewed"):
                broker.execute("test",{"id":"deny","operation":"action","action":"unreviewed","arguments":{}})
            for _ in range(2):
                steps = run(source,binding,["receipts-agree"],execute=broker.execute,
                            retain=write_once,directory=target,
                            utility=lambda *args:use_utility(registry,utilities,binding,*args))
                receipts = steps[0]["receipts"]
                self.assertEqual([r["request"]["id"] for r in receipts],["left","right","compare"])
                self.assertEqual(receipts[-1]["result"]["utility"]["revision"],"approved")
        self.assertEqual(registry.call.call_count,2)
        with self.assertRaisesRegex(ValueError,"must consume"):
            use_utility(registry,utilities,binding,"test-step",{
                "id":"compare", "operation":"utility", "tool":tool, "arguments":{"left":10,"right":10},
            },{})

    def test_release_receipt_delivers_without_the_stage_watcher(self):
        from native_receiver import DisposablePreparation

        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            preparation = object.__new__(DisposablePreparation)
            preparation.production = directory/"controller"
            preparation.staging = directory/"absent-mirror"
            preparation.host = directory/"disposable"
            evidence, data = b"release evidence", b"reviewed executable"
            manifest, binary = hashlib.sha256(evidence).hexdigest(), hashlib.sha256(data).hexdigest()
            receipt = {"release_evidence_sha256":manifest,"artifact_sha256":binary}
            for folder, name, contents in (("releases",manifest+".json",evidence),("artifacts",binary,data)):
                path = preparation.production/folder/name
                path.parent.mkdir(parents=True)
                path.write_bytes(contents)
                path.chmod(0o700)
            preparation.transfer_staged(receipt)
            preparation.transfer_staged(receipt)
            self.assertEqual((preparation.host/"artifacts"/binary).read_bytes(),data)
            (preparation.host/"artifacts"/binary).write_bytes(b"corrupt")
            with self.assertRaisesRegex(ValueError,"differs from its release receipt"):
                preparation.transfer_staged(receipt)

    def test_publish_only_the_composed_fast_forward_and_reconcile(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            repo=root/"work"
            remote=root/"origin"
            repo.mkdir()
            remote.mkdir()
            git(repo,"init","-qb","main")
            git(repo,"config","user.name","Fixture")
            git(repo,"config","user.email","fixture@example.invalid")
            git(remote,"init","--bare","-q")
            (repo/"base").write_text("common input\n")
            git(repo,"add",".")
            git(repo,"commit","-qm","base")
            base=git(repo,"rev-parse","HEAD")
            git(repo,"push",str(remote),"HEAD:refs/heads/main")
            canonical=CanonicalGit(repo,str(remote))
            self.assertEqual(canonical.head(),base)
            canonical.retain(base)
            candidates=[]
            for name in ("first","second"):
                git(repo,"switch","-c",name,base)
                (repo/name).write_text(name)
                git(repo,"add",name)
                git(repo,"commit","-qm",name)
                commit=git(repo,"rev-parse","HEAD")
                git(repo,"update-ref","refs/ascin/pins/"+commit,commit)
                candidates.append((base,commit))
            git(repo,"switch","-c","installed-only",base)
            (repo/"installed-config").write_text("retain production behavior")
            git(repo,"add","installed-config")
            git(repo,"commit","-qm","production-only source")
            serving=git(repo,"rev-parse","HEAD")
            git(repo,"update-ref","refs/ascin/pins/"+serving,serving)
            git(repo,"switch","main")
            candidate=subprocess.check_output([HUB,"compose-batch-source",repo,root/"private"/"index"],
                input=json.dumps({"head":base,"serving":serving,"members":candidates}),text=True).strip()
            self.assertEqual(git(repo,"rev-parse","HEAD"),base)
            self.assertEqual(git(repo,"ls-tree","--name-only",candidate).splitlines(),["base","first","installed-config","second"])
            stage={"release_id":"production-release","manifest_sha256":"a"*64}
            receiver=object.__new__(BatchTargets)
            receiver.git=canonical
            receiver.core = Mock()
            receiver.core.call.return_value = []
            batch={"request":{"expected_main":base},"proof":{
                "verify":{"id":"verify","result":{"commit":candidate,"artifact_sha256":"b"*64,"release":stage}},
                "accept_combined":{"report":"accept","outcome":{"outcome":"passed"}},
            }}
            inputs={"expected_main":base,"source":candidate,"artifact_sha256":"b"*64,"release":stage,
                    "disposable_verification":"verify","combined_acceptance":"accept"}
            with self.assertRaises(ValueError):
                receiver.publish("publish",{**inputs,"combined_acceptance":"unrelated"},batch)
            self.assertEqual(canonical.head(),base)
            receipt=receiver.publish("publish",inputs,batch)
            self.assertEqual(receipt["new"],candidate)
            self.assertEqual(canonical.head(),candidate)
            self.assertEqual(receiver.publish("publish",inputs,batch),receipt)
            with self.assertRaises(ValueError):
                canonical.publish(candidate,base)
            with self.assertRaises(ValueError):
                canonical.publish(base,candidates[0][1])
            self.assertEqual(canonical.head(),candidate)

    def test_cancelled_publication_observes_only_original_effect(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, remote = root/"work", root/"origin"
            repo.mkdir()
            remote.mkdir()
            git(repo,"init","-qb","main")
            git(repo,"config","user.name","Fixture")
            git(repo,"config","user.email","fixture@example.invalid")
            git(remote,"init","--bare","-q")
            (repo/"data").write_text("base")
            git(repo,"add",".")
            git(repo,"commit","-qm","base")
            base = git(repo,"rev-parse","HEAD")
            git(repo,"push",str(remote),"HEAD:refs/heads/main")
            (repo/"data").write_text("candidate")
            git(repo,"commit","-qam","candidate")
            candidate = git(repo,"rev-parse","HEAD")
            receiver = object.__new__(BatchTargets)
            receiver.git = CanonicalGit(repo,str(remote))
            receiver.ledger = root/"ledger"
            receiver.ledger.mkdir()
            hold = {"held":True,"invocation":"original","base":base,"candidate":candidate,
                    "operation":{"id":"original","state":"failed"}}
            batch = {"id":"batch","stage":"cancelled-publication","request":{"expected_main":base},
                     "proof":{"source":candidate,"cancelled_publication":hold}}
            inputs = {"batch":"batch","phase":"cancelled-publication-observation","expected_main":base}
            self.assertTrue(receiver.generation("observe",inputs,batch)["no_effect"])
            (receiver.ledger/"git-publication-original.json").write_text("{}")
            with self.assertRaises(PublicationPending):
                receiver.generation("observe",inputs,batch)
            self.assertEqual(receiver.git.head(),base)
            git(repo,"push",str(remote),"HEAD:refs/heads/main")
            result = receiver.generation("observe",inputs,batch)
            self.assertEqual(result["main"],candidate)
            self.assertEqual(receiver.generation("observe",inputs,batch),result)
            self.assertEqual((receiver.ledger/"git-publication-original.json").read_text(),"{}")
            with self.assertRaises(ValueError):
                receiver.promote("install",{},batch)

    def test_composition_retains_and_repairs_only_the_frozen_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            git(repo, "init", "-qb", "main")
            git(repo, "config", "user.name", "Fixture")
            git(repo, "config", "user.email", "fixture@example.invalid")

            def commit(message):
                git(repo, "add", ".")
                git(repo, "commit", "-qm", message)
                revision = git(repo, "rev-parse", "HEAD")
                git(repo, "update-ref", "refs/ascin/pins/" + revision, revision)
                return revision

            retained_context = "# retained context\n" * 10000
            (repo/"shared.py").write_text("feature = 'base'\n" + retained_context)
            base = commit("base")
            git(repo, "switch", "-qc", "first", base)
            (repo/"shared.py").write_text("feature = 'first'\n" + retained_context)
            first = commit("first")
            git(repo, "switch", "-qc", "second", base)
            (repo/"shared.py").write_text("feature = 'second'\n" + retained_context)
            (repo/"second-only").write_text("keep this change")
            second = commit("second")
            git(repo, "switch", "-qc", "third", base)
            (repo/"third-only").write_text("apply after the repair")
            third = commit("third")
            git(repo, "switch", "-q", "main")
            inputs = {"head":base,"serving":base,"members":[[base,first],[base,second],[base,third]]}
            def compose(repairs):
                return subprocess.run([HUB,"compose-batch-source",repo,repo/".git"/"private.index"],
                                      input=json.dumps({**inputs,"repairs":repairs}),
                                      text=True,capture_output=True)
            conflicted = compose([])
            self.assertEqual(conflicted.returncode, 0, conflicted.stderr)
            conflict = json.loads(conflicted.stdout)
            self.assertEqual(conflict["paths"], ["shared.py"])
            self.assertEqual(conflict["delta"], second)
            checkpoint = conflict["checkpoint"]
            conflict_text = git(repo, "show", checkpoint+":shared.py")
            self.assertGreater(len(conflict_text.encode()), 128 * 1024)
            self.assertIn(">>>>>>> incoming-member", conflict_text)
            repair = {"checkpoint":checkpoint,"files":{"shared.py":"feature = ('first', 'second')\n" + retained_context}}
            self.assertNotEqual(compose([{**repair,"checkpoint":first}]).returncode, 0)
            self.assertNotEqual(compose([{**repair,"files":{**repair["files"],"third-only":"bad"}}]).returncode, 0)
            oversized = {**repair,"files":{"shared.py":"x" * (512 * 1024 + 1)}}
            self.assertNotEqual(compose([oversized]).returncode, 0)
            fixed = compose([repair])
            self.assertEqual(fixed.returncode, 0, fixed.stderr)
            self.assertEqual(compose([repair]).stdout, fixed.stdout)
            candidate = json.loads(fixed.stdout)["commit"]
            self.assertEqual(git(repo,"ls-tree","--name-only",candidate).splitlines(),
                             ["second-only","shared.py","third-only"])
            self.assertEqual(git(repo,"show",candidate+":shared.py"), repair["files"]["shared.py"].strip())
            self.assertEqual(git(repo,"rev-parse","HEAD"), base)
            self.assertEqual(git(repo,"status","--porcelain"), "")

    def test_authored_migration_retains_only_catalog_and_sql_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            git(repo,"init","-qb","main")
            git(repo,"config","user.name","Fixture")
            git(repo,"config","user.email","fixture@example.invalid")
            (repo/"src").mkdir()
            (repo/"src"/"store.rs").write_text('const MIGRATIONS: [(&str, &str); 1] = [\n    ("base.v1", ""),\n];\n')
            git(repo,"add",".")
            git(repo,"commit","-qm","base")
            base = git(repo,"rev-parse","HEAD")
            git(repo,"update-ref","refs/ascin/pins/"+base,base)
            args = {"base":base,"id":"test-field","from_schema":1,"sql":"ALTER TABLE jobs ADD COLUMN test TEXT;"}
            def append(data):
                return subprocess.run([HUB,"append-batch-migration",repo,repo/".git"/"migration.index"],
                    input=json.dumps(data),text=True,capture_output=True)
            authored = append(args)
            self.assertEqual(authored.returncode,0,authored.stderr)
            result = json.loads(authored.stdout)
            self.assertEqual(result["migration"],"test-field.v2")
            self.assertEqual(git(repo,"diff-tree","--no-commit-id","--name-only","-r",result["commit"]).splitlines(),
                             [result["path"],"src/store.rs"])
            self.assertIn("PRAGMA user_version=2;",git(repo,"show",result["commit"]+":"+result["path"]))
            self.assertEqual(append(args).stdout,authored.stdout)
            self.assertNotEqual(append({**args,"from_schema":2}).returncode,0)
            self.assertEqual(git(repo,"status","--porcelain"),"")

    def test_colliding_schema_42_members_rehearse_from_41_and_an_applied_42(self):
        import migration_package as migrations
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            git(repo,"init","-qb","main")
            git(repo,"config","user.name","Fixture")
            git(repo,"config","user.email","fixture@example.invalid")
            src = repo/"src"
            src.mkdir()
            (src/"baseline.sql").write_text("CREATE TABLE jobs(id INTEGER PRIMARY KEY, title TEXT);")
            catalog = ("const MIGRATIONS: [(&str, &str); 41] = [\n" +
                       "".join(f'    ("baseline.v{version}", include_str!("baseline.sql")),\n'
                               for version in range(1,42)) + "];\n")
            (src/"store.rs").write_text(catalog)
            git(repo,"add",".")
            git(repo,"commit","-qm","schema 41")
            base = git(repo,"rev-parse","HEAD")
            git(repo,"update-ref","refs/ascin/pins/"+base,base)
            def append(commit, schema, name, sql):
                completed = subprocess.run([HUB,"append-batch-migration",repo,repo/".git"/"migration.index"],
                    input=json.dumps({"base":commit,"from_schema":schema,"id":name,"sql":sql}),
                    text=True,capture_output=True,check=True)
                return json.loads(completed.stdout)["commit"]
            left_sql = "ALTER TABLE jobs ADD COLUMN hint TEXT; UPDATE jobs SET hint=title;"
            right_sql = "CREATE TABLE receipts(job INTEGER PRIMARY KEY, title TEXT); INSERT INTO receipts SELECT id,title FROM jobs;"
            left = append(base,41,"job-hint",left_sql)
            right = append(base,41,"receipt-copy",right_sql)
            members = [{"issue":issue,"publication":{"base":base,"commit":commit}}
                       for issue,commit in (("hint",left),("receipt",right))]
            review = migrations.collision_evidence(repo,members)
            self.assertEqual(set(review["collisions"]), {"42"})
            def compose(repairs):
                result = subprocess.run([HUB,"compose-batch-source",repo,repo/".git"/"batch.index"],
                    input=json.dumps({"head":left,"serving":left,"members":[[base,left],[base,right]],"repairs":repairs}),
                    capture_output=True,text=True,check=True)
                return json.loads(result.stdout)
            conflict = compose([])
            self.assertEqual(conflict["paths"], ["src/store.rs"])
            fixed = compose([{"checkpoint":conflict["checkpoint"],
                              "files":{"src/store.rs":git(repo,"show",left+":src/store.rs")+"\n"}}])
            reconciled = append(fixed["commit"],42,"receipt-copy",right_sql)
            starts = [{"release":"old","schema_version":41,"commit":base},
                      {"release":"already-hints","schema_version":42,"commit":left}]
            receiver = object.__new__(BatchTargets)
            receiver.host = repo/"disposable"
            receiver.coordinator = repo/"controller"
            receiver.ledger = repo/"ledger"
            (receiver.coordinator/"artifacts").mkdir(parents=True)
            (receiver.coordinator/"artifacts"/"fixture").symlink_to(HUB)
            (receiver.coordinator/"journal.json").write_text(
                json.dumps({"pending":None,"selected":{"artifact_sha256":"fixture"}}))
            receiver.native = Mock()
            receiver.native.disposable.pool = None
            receiver.git = Mock(repository=repo)
            receiver.git.head.return_value = left
            receiver.current = Mock(return_value=(None,starts[0]))
            receiver.policy = {"allow_reviewed_migrations":True}
            detected = receiver.compose("composition", {"main":left,"previous":starts[1],"members":members,
                "repairs":[],"membership_sha256":"sealed"}, {"id":"batch","request":{"workflow_version":4},"proof":{}})
            collision = detected["migration_collision"]
            self.assertEqual(collision["starts"], tuple(starts))
            self.assertEqual(collision["starting_catalogs"]["already-hints"][-1]["id"],"job-hint.v42")
            self.assertEqual(collision["collisions"],review["collisions"])
            package = migrations.candidate_package(repo,reconciled,43,starts)
            paths = {"old":["job-hint.v42","receipt-copy.v43"],"already-hints":["receipt-copy.v43"]}
            migrations.verify_plan(package, {"schema_version":43,"paths":paths,"intent":"Preserve titles and hints."})
            migrations.verify_member_intents(package,review["members"],{
                "hint":{"preserve":"Keep existing hints.","scripts":["job-hint.v42"]},
                "receipt":{"preserve":"Copy existing titles.","scripts":["receipt-copy.v43"]}})
            with self.assertRaisesRegex(ValueError,"installed migration history"):
                migrations.candidate_package(repo,reconciled,43,
                    [{"release":"other-schema-42","schema_version":42,"commit":right}])
            for start in package["starts"]:
                db = sqlite3.connect(repo/(start["release"]+".sqlite"))
                db.executescript("CREATE TABLE jobs(id INTEGER PRIMARY KEY,title TEXT);"
                                 "INSERT INTO jobs VALUES (1,'keep me'); PRAGMA user_version=41;")
                if start["schema_version"] == 42:
                    db.executescript(left_sql+" PRAGMA user_version=42; UPDATE jobs SET hint='already kept';")
                db.close()
                for _ in range(2):
                    with sqlite3.connect(repo/(start["release"]+".sqlite")) as db:
                        version = db.execute("PRAGMA user_version").fetchone()[0]
                        for script in start["scripts"][version-start["schema_version"]:]:
                            db.executescript(migrations.git_file(repo,reconciled,script["path"]).decode())
                        self.assertEqual(db.execute("PRAGMA user_version").fetchone(),(43,))
                        wanted = "already kept" if start["schema_version"] == 42 else "keep me"
                        self.assertEqual(db.execute("SELECT title,hint FROM jobs").fetchall(),[("keep me",wanted)])
                        self.assertEqual(db.execute("SELECT * FROM receipts").fetchall(),[(1,"keep me")])

    def test_isolated_disposable_reservations_survive_replay_and_keep_other_targets(self):
        import socket
        import shutil
        from unittest.mock import patch
        from fresh_disposable import Pool, read
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            template, production, storage, repo = (root/name for name in ("template","production","pool","repo"))
            for item in (template,production,storage,repo):
                item.mkdir()
            (template/"bootstrap").mkdir()
            (template/"bootstrap"/"fixture").write_text("trusted bootstrap")
            (production/"approval.pub").write_bytes(b"distinct key")
            key = root/"disposable.pem"
            subprocess.run(["openssl","genpkey","-algorithm","ed25519","-out",key],check=True)
            with socket.socket() as first_socket, socket.socket() as second_socket:
                first_socket.bind(("127.0.0.1",0))
                second_socket.bind(("127.0.0.1",0))
                ports = [first_socket.getsockname()[1],second_socket.getsockname()[1]]
            pool = Pool({"root":str(storage),"approval_key":str(key),"ports":ports},template,production,repo)
            first = pool.reserve("alpha","reviewed-alpha")
            second = pool.reserve("beta","reviewed-beta")
            self.assertNotEqual(read(first/"host.json")["port"],read(second/"host.json")["port"])
            self.assertEqual(pool.reserve("alpha","reviewed-alpha"),first)
            with self.assertRaisesRegex(TimeoutError,"slots are occupied"):
                pool.reserve("gamma","reviewed-gamma")
            git(repo,"init","-qb","main")
            artifact = "a"*64
            shutil.copy2(HUB,first/"artifacts"/artifact)
            # The built coordinator can initialize a closed SQLite dataset without listening or admitting work.
            # Pool isolation itself adds bwrap around this entry point on the enrolled host.
            dataset = first/"datasets"/"exercise"
            dataset.mkdir()
            subprocess.run([HUB,"initialize-disposable",repo,dataset],check=True,capture_output=True)
            self.assertTrue((dataset/"coordination.sqlite").is_file())
            self.assertFalse((dataset/"coordination.sqlite-wal").exists())
            with patch("fresh_disposable.subprocess.run") as stop:
                stop.return_value.stdout = "ActiveState=inactive\nMainPID=0\nControlPID=0\n"
                reset = pool.release("alpha","reviewed-alpha")
                self.assertTrue(reset["released"])
                self.assertEqual(pool.release("alpha","reviewed-alpha"), reset)
                self.assertEqual(sum("stop" in call.args[0] for call in stop.call_args_list), 1)
            self.assertTrue(second.is_dir())
            self.assertTrue(production.is_dir())

    def test_flow_component_restarts_once_and_rolls_back_if_unhealthy(self):
        import runtime_install as runtime
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo = root/"repo"
            repo.mkdir()
            git(repo,"init","-qb","main")
            git(repo,"config","user.name","Fixture")
            git(repo,"config","user.email","fixture@example.invalid")
            (repo/"flow").mkdir()
            def revision(text):
                (repo/"flow"/"ascin_flow.py").write_text(text)
                git(repo,"add",".")
                git(repo,"commit","-qm",text)
                return git(repo,"rev-parse","HEAD")
            before = revision("before")
            after = revision("after")
            broken = revision("broken")
            target = root/"installer"
            target.mkdir()
            first, second, third = (runtime.package(repo,commit,target/"versions") for commit in (before,after,broken))
            (target/"current").symlink_to(target/"versions"/first["sha256"])
            class FixtureService:
                count = 0
                def pid(self):
                    return 1000+self.count
                def restart(self):
                    self.count += 1
                    folder = (target/"current").resolve()
                    if folder.name != third["sha256"]:
                        runtime.atomic_record(target/"health.json",{"pid":self.pid(),"component":folder.name,
                             "source":runtime.read(folder/"component.json")["source"],"hub":"fixture","generation":2})
            service = FixtureService()
            installer = runtime.Installer(target,"flow.service","fixture",service)
            good = installer.activate("paired-release",second["sha256"],2)
            self.assertEqual(good["phase"],"confirmed")
            self.assertEqual(installer.activate("paired-release",second["sha256"],2),good)
            self.assertEqual(service.count,1)
            # Terminate waiting immediately in the isolated broken-service fixture.
            from unittest.mock import patch
            with patch.object(installer,"_wait",side_effect=[ValueError("unhealthy"),good["evidence"]]):
                with self.assertRaisesRegex(ValueError,"unhealthy"):
                    installer.activate("broken-release",third["sha256"],2)
            self.assertEqual(installer.selected(),second["sha256"])
            self.assertEqual(runtime.read(target/"activation-broken-release.json")["phase"],"rolled-back")

    def test_production_checks_keep_independent_member_dispositions(self):
        runtime = object.__new__(BatchTargets)
        api = Mock()
        def response(method, path):
            if path == "/unavailable":
                raise TimeoutError("waiting for the fixture")
            return {"count":2}
        api.call.side_effect = response
        members = [{"issue":name} for name in ("pass","fail","blocked")]
        probes = {
            "pass":[{"path":"/pass","method":"GET","field":["count"],"equals":2}],
            "fail":[{"path":"/fail","method":"GET","field":["count"],"equals":3}],
            "blocked":[{"path":"/unavailable","method":"GET","field":["count"],"equals":2}],
        }
        selected = {"release":"released","generation":2,"commit":"candidate","artifact_sha256":"artifact"}
        result = runtime.production_checks(api,members,selected,probes,approved=True)
        self.assertEqual({issue:check["status"] for issue,check in result.items()},
                         {"pass":"passed","fail":"failed","blocked":"blocked"})
        self.assertEqual(result["pass"]["observations"][0]["observed"],2)
        self.assertFalse(result["blocked"]["passed"])

    def test_batch_updates_an_installed_flow_runtime_after_main_already_changed(self):
        import runtime_install as runtime
        from ascin_flow import digest

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, remote = root/"source", root/"remote"
            repo.mkdir()
            remote.mkdir()
            git(repo, "init", "-qb", "main")
            git(repo, "config", "user.name", "Fixture")
            git(repo, "config", "user.email", "fixture@example.invalid")
            git(remote, "init", "--bare", "-q")
            (repo/"flow").mkdir()
            entry = repo/"flow"/"ascin_flow.py"
            entry.write_text("before")
            git(repo, "add", ".")
            git(repo, "commit", "-qm", "previous Flow")
            previous = git(repo, "rev-parse", "HEAD")
            entry.write_text("after")
            git(repo, "commit", "-qam", "updated Flow")
            candidate = git(repo, "rev-parse", "HEAD")
            git(repo, "push", str(remote), "main")
            canonical = CanonicalGit(repo, str(remote))
            self.assertEqual(canonical.head(), candidate)
            self.assertEqual(canonical.git("diff", "--name-only", canonical.head(), candidate), "")
            production, disposable = {"commit":candidate,"generation":2}, {"commit":candidate,"generation":4}

            def receiver(side, selected, installed):
                target = object.__new__(BatchTargets)
                target.side, target.host, target.git, target.ledger = side, root/side, canonical, root/"ledger"
                target.host.mkdir()
                policy = {"root":str(target.host),"unit":side+".service","hub":side,"verification_program":"/probe"}
                target.policy = {"flow_runtime":policy}
                target.current = Mock(return_value=(None, selected))
                package = runtime.package(repo, installed, target.host/"versions")
                (target.host/"current").symlink_to(target.host/"versions"/package["sha256"])
                runtime.atomic_record(target.host/"health.json", {"pid":123,"source":installed,"component":package["sha256"],
                    "hub":side,"generation":selected["generation"]})
                return target

            prod, test = receiver("production", production, previous), receiver("disposable", disposable, candidate)
            request = {"workflow_version":4,"expected_main":candidate}
            batch = {"request":request,"proof":{"previous":production}}
            from unittest.mock import patch
            with patch.object(runtime.Service, "pid", return_value=123):
                generation = prod.generation("generation",{"phase":"generation","expected_main":candidate},batch)
                batch["proof"]["generation"] = {"result":generation}
                component, baselines = test.runtime_readiness(candidate, disposable, batch)
                self.assertEqual(component["source"], candidate)
                self.assertEqual(baselines["production"]["source"], previous)
                self.assertEqual(baselines["disposable"]["files_sha256"], digest({"ascin_flow.py":runtime.digest(b"after")}))
                plan = {"runtime_baselines":baselines}
                prod.require_runtime_baseline(plan, production)
                test.require_runtime_baseline(plan, disposable)
                old_health = runtime.read(prod.host/"health.json")
                (prod.host/"current").unlink()
                (prod.host/"current").symlink_to(
                    prod.host/"versions"/runtime.package(repo,candidate,prod.host/"versions")["sha256"])
                runtime.atomic_record(prod.host/"health.json", {**old_health,"source":candidate,"component":component["sha256"]})
                with self.assertRaisesRegex(ValueError, "production Flow runtime changed"):
                    prod.require_runtime_baseline(plan, production)
                batch["proof"]["generation"]["result"] = prod.generation(
                    "generation",{"phase":"generation","expected_main":candidate},batch)
                self.assertIsNone(test.runtime_readiness(candidate,disposable,batch)[0])

                # A Core-only commit changes the source pin but leaves the running Flow files equal.
                (repo/"core").write_text("Core-only change")
                git(repo,"add","core")
                git(repo,"commit","-qm","Core-only change")
                self.assertIsNone(test.runtime_readiness(git(repo,"rev-parse","HEAD"),disposable,batch)[0])

    def test_migrator_supplies_paths_for_frozen_starts_under_receiver_policy(self):
        runtime = object.__new__(BatchTargets)
        runtime.host = Path("/disposable")
        runtime.policy = {"allowed_migrations":["add-hints.v38"]}
        disposable = {"release":"disposable-base","schema_version":37,"deployment":"baseline","generation":4}
        production = {"release":"production-base","schema_version":37}
        paths = {"disposable-base":["add-hints.v38"],"production-base":["add-hints.v38"]}
        migration = {"schema_version":38,"paths":paths,"intent":"Preserve jobs and add hints."}
        runtime.current = Mock(return_value=(None,disposable))
        batch = {"request":{"workflow_version":2},"proof":{"previous":production,
            "migration-baselines":{"result":{"disposable":disposable}},
            "migrator":{"outcome":{"detail":json.dumps(migration)}}}}
        self.assertEqual(runtime.target_inputs("prepare",batch),(disposable,38,paths))
        runtime.policy["allowed_migrations"]=[]
        with self.assertRaisesRegex(ValueError, "outside the enrolled"):
            runtime.target_inputs("prepare",batch)
        runtime.current.return_value=(None,{**disposable,"generation":5})
        with self.assertRaisesRegex(ValueError, "changed after Migrator"):
            runtime.target_inputs("prepare",batch)

    def test_deferred_scenario_requires_reviewed_actions_and_replays_settled_receipts(self):
        import batch_scenario
        import installed_checks
        from ascin_flow import digest, encode

        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            runner = target/"action"
            runner.write_text("#!/usr/bin/python3\n"
                "import json, sys\n"
                "from pathlib import Path\n"
                "r=json.load(sys.stdin)\n"
                "with Path(sys.argv[1]).open('a') as log: log.write(r['step']+'\\n')\n"
                "fields = {'value': True, 'gate': 'dynamic-gate'} if r['step']=='notice' "
                "else {'value': r['arguments']['gate']=='dynamic-gate'}\n"
                "print(json.dumps({'request_id': r['request_id'], 'fields': fields, "
                "'receipts': ['cb-'+64*'a']}))\n")
            runner.chmod(0o700)
            count = target/"count"
            count.touch()
            policy = {"observe":{"program":str(runner),"config":str(count),"inputs":["gate"],
                                 "fields":["value","gate"],"receipt_tools":["flow.notice.v1"]}}
            # The config digest is frozen at readiness. Use a separate effect log from the config.
            log = target/"log"
            count.write_text(str(log))
            runner.write_text(runner.read_text().replace("Path(sys.argv[1]).open", "Path(Path(sys.argv[1]).read_text()).open"))
            steps = [{"id":"notice","action":"observe","arguments":{},"field":"value","equals":True},
                     {"id":"resume","action":"observe","arguments":{"gate":{"from":"notice","field":"gate"}},
                      "field":"value","equals":True}]
            with self.assertRaisesRegex(ValueError, "earlier enrolled field"):
                batch_scenario.prepare([steps[0], {**steps[1], "arguments":{"gate":{"from":"notice","field":"secret"}}}],
                                       ["notice", "resume"], policy)
            plan = {"plan":{"assertions":["notice","resume"]}}
            artifact, source, member_source = "a"*64, "b"*40, "c"*40
            selection = {"release":"batch-release","commit":source,"artifact_sha256":artifact,"generation":2}
            member = {"issue":"member","disposable_verification":"individual-verify","artifact_sha256":artifact,
                      "publication":{"commit":member_source},"batch_acceptance":plan}
            runtime = object.__new__(BatchTargets)
            runtime.ledger = runtime.host = target
            runtime.policy = {"batch_scenario_actions":policy}
            runtime.native = Mock()
            runtime.native.disposable.installed_reads = {}
            runtime.open = Mock()
            runtime.core = Mock()
            runtime.core.call.return_value = {"state":"succeeded","result":{"passed":True,"commit":member_source,
                "artifact_sha256":artifact,"installed_checks":{"issue":"member","recipe":None,"batch_acceptance":plan}}}
            runtime.core.call.side_effect = lambda method, path, body=None: (
                {} if path == "/resolve/batch-utilities" else runtime.core.call.return_value)
            runtime.target_inputs = Mock(return_value=(selection, 40, {}))
            runtime.launcher_for = Mock()
            runtime.runtime_readiness = Mock(return_value=(None, {}))
            runtime.native.hosts = {"production":target,"disposable":target}
            prepared = {"id":"prepare","result":{"selected":selection}}
            combined = {"schema":installed_checks.SCHEMA,"steps":[
                {"id":"interaction","operation":"hub.field.v1","field":"generation","equals":2}]}
            def combined_artifact(value):
                raw = encode(value).encode()
                runtime.native.read_probe_artifact.return_value = raw
                batch["proof"]["plan_checks"]["recipe"] = {"invocation":"recipe","sha256":hashlib.sha256(raw).hexdigest(),
                                                            "size":len(raw)}
            batch = {"id":"batch","request":{"workflow_version":4},"proof":{"plan_checks":{},
                     "previous":{**selection,"schema_version":40},"prepare":prepared}}
            inputs = {"source":source,"membership_sha256":"d"*64,"members":[member],
                      "deployment":"prepare","artifact_sha256":artifact}
            runtime.target_inputs.return_value = ({**selection,"schema_version":40}, 40, {})
            combined_artifact(combined)
            with self.assertRaisesRegex(ValueError,"exactly the members"):
                runtime.readiness("ready", inputs, batch)
            tool = "utility.match-observation.v1"
            utility = {"inputs":["left", "right"], "required":["left", "right"], "fields":["matches"],
                       "implementation":{"tool":tool, "revision":"checked", "commit":"b"*40}}
            runtime.policy["test_programs"] = {"hub":"scratch", "identities":{}}
            combined_artifact({**combined, "programs":["member"], "program_actions":["observe"],
                               "program_utilities":[tool], "program_requirements":{"member":[]}})
            with self.assertRaisesRegex(ValueError, "register the selected"):
                runtime.readiness("ready", inputs, batch)
            runtime.scenario_utilities = Mock(return_value={tool:utility})
            deferred = runtime.readiness("ready", inputs, batch)
            self.assertEqual(deferred["recipes"]["members"]["member"], {"batch_acceptance":plan,"program":None,"program_requirements":[]})
            self.assertEqual(deferred["recipes"]["program_utilities"], {tool:utility})
            self.assertEqual(deferred["recipes"]["program_actions"]["observe"]["receipt_tools"], ["flow.notice.v1"])
            plan["program_requirements"] = [{"operation":"utility", "tool":tool}]
            combined_artifact({**combined, "programs":["member"]})
            from_tester = runtime.readiness("ready", inputs, batch)
            self.assertEqual(from_tester["recipes"]["program_utilities"], {tool:utility})
            self.assertEqual(from_tester["recipes"]["members"]["member"]["program_requirements"], plan["program_requirements"])
            combined_artifact({**combined, "programs":["member"], "program_requirements":{"member":[]}})
            with self.assertRaisesRegex(ValueError, "changed Tester program requirements"):
                runtime.readiness("ready", inputs, batch)
            del plan["program_requirements"]
            combined_artifact({**combined, "programs":["member"]})
            with self.assertRaisesRegex(ValueError, "Program readiness:"):
                runtime.readiness("ready", inputs, batch)
            request = {"operation":"request", "identity":"reader", "method":"GET", "path":"/absent"}
            combined_artifact({**combined, "programs":["member"],
                               "program_requirements":{"member":[request]}})
            with self.assertRaisesRegex(ValueError, "Program readiness:"):
                runtime.readiness("ready", inputs, batch)
            runtime.policy["test_programs"]["identities"] = {
                "reader":{"routes":[{"method":"GET", "path":"/absent"}]}}
            ready = runtime.readiness("ready", inputs, batch)
            self.assertEqual(ready["recipes"]["members"]["member"]["program_requirements"], [request])
            runtime.policy["test_programs"].update(hub="fixture",restart=True)
            self.assertNotIn("restart_unit", runtime.readiness("ready", inputs, batch)["recipes"]["members"]["member"])
            combined_artifact({**combined, "programs":["member"], "program_requirements":{"member":[{"operation":"restart"}]}})
            with self.assertRaisesRegex(ValueError, "requires an enrolled service unit"):
                runtime.readiness("ready", inputs, batch)
            runtime.policy["flow_runtime"] = {"root":str(target),"unit":"fixture-flow.service","hub":"fixture"}
            restart_ready = runtime.readiness("ready", inputs, batch)
            restart_recipe = restart_ready["recipes"]["members"]["member"]
            self.assertEqual(restart_recipe["restart_unit"], "fixture-flow.service")
            restart_plan = target/"restart-readiness.json"
            write_once(restart_plan,{"program_policy_sha256":restart_ready["program_policy_sha256"],
                                     "recipes":{"members":{"member":restart_recipe}}})
            runtime.policy["flow_runtime"]["unit"] = "different-flow.service"
            with patch.object(runtime,"plan_path",return_value=restart_plan), patch.object(runtime,"current") as serving:
                with self.assertRaisesRegex(ValueError,"restart unit changed"):
                    runtime.test_program("execute",{"member":"member","verification":"verified","recipe":{}},
                        {"proof":{"verify":{"id":"verified","result":{"deferred_programs":{"member":restart_recipe}}}}})
                serving.assert_not_called()
            del runtime.policy["flow_runtime"]
            combined_artifact({**combined, "scenarios":{"member":steps}})
            with self.assertRaisesRegex(ValueError,"outside the action policy"):
                batch_scenario.prepare([{**steps[0],"arguments":{"url":"https://invalid"}}, steps[1]],
                                       plan["plan"]["assertions"], policy)
            ready = runtime.readiness("ready", inputs, batch)
            write_once(runtime.plan_path(batch), {**inputs,"recipes":ready["recipes"],
                "targets":{"production":{"stage":{"publication":"public","manifest_sha256":"e"*64}},
                           "disposable":{"stage":{"publication":"combined"},"rehearsal":"migration"}},
                "runner_policy_sha256":digest({}),"regressions":{"member":"regression"}})
            api = Mock()
            api.call.side_effect = lambda method, path: {"hub":"scratch"} if path=="/hub" else {
                "id":path.rsplit("/",1)[-1],"tool":"flow.notice.v1","state":"succeeded"}
            runtime.current = Mock(return_value=(api,selection))
            runtime.native.run_check.return_value = {"passed":True}
            checked = runtime.verify("verify", inputs, batch)
            self.assertEqual(runtime.verify("verify", inputs, batch), checked)
            self.assertEqual(log.read_text().splitlines(), ["notice","resume"])
            proof = checked["member_results"]["member"]["batch_acceptance"]
            self.assertEqual(proof["binding"], plan)
            self.assertEqual(proof["target"], selection)
            self.assertEqual([item["id"] for item in proof["steps"]], ["notice","resume"])
            count.write_text("different reviewed scope")
            with self.assertRaisesRegex(ValueError,"policy changed after Reviewer"):
                runtime.verify("verify", inputs, batch)

    def test_registered_utility_carries_pinned_execution_and_installed_receipts(self):
        import batch_scenario

        tool = "utility.match-observation.v1"
        pin = {"revision":"approved", "commit":"b"*40}
        utility = {"inputs":["left","right"], "required":["left","right"], "fields":["matches"],
                   "implementation":{"tool":tool,"activation":"activation",**pin}}
        with tempfile.TemporaryDirectory() as directory:
            ledger = Path(directory)
            program = ledger/"action"
            program.write_text("#!/usr/bin/env python3\n")
            steps = [{"id":"notice","action":"observe","arguments":{},"field":"gate","equals":"gate-1"},
                     {"id":"matches","action":tool,"arguments":{"left":{"from":"notice"},"right":"gate-1"},
                      "field":"matches","equals":True}]
            actions = {"observe":{"program":str(program),"inputs":[],"fields":["gate"],"receipt_tools":["notice.v1"]}}
            plan = batch_scenario.prepare(steps, ["notice","matches"], actions, {tool:utility})
            registry = Mock()
            api = Mock()
            api.call.return_value = {"id":"notice-receipt","tool":"notice.v1","state":"succeeded"}
            def invoke(method, path, body):
                if path.startswith("/jobs/"):
                    return {}
                self.assertEqual(body["expected_tool_revision"],"approved")
                self.assertEqual(body["input"],{"left":"gate-1","right":"gate-1"})
                return {"id":path.rsplit("/",1)[1],"tool":tool,"job":{"id":body["job"]},
                        "state":"succeeded","implementation":pin,"result":{"matches":True}}
            registry.call.side_effect = invoke
            with patch.object(batch_scenario.subprocess,"run") as executable:
                def observe(*args, **kwargs):
                    request = json.loads(kwargs["input"])
                    return Mock(returncode=0,stdout=json.dumps({"request_id":request["request_id"],
                        "fields":{"gate":"gate-1"},"receipts":["notice-receipt"]}))
                executable.side_effect = observe
                for _ in range(2):
                    verified = batch_scenario.run(api,plan,{"batch":"batch","target":{"generation":4}},
                        ledger,read=lambda path:json.loads(path.read_text()),retain=write_once,registry=registry)
                    result = verified[-1]
                    self.assertEqual(result["utility"]["revision"],"approved")
                    self.assertEqual(result["receipts"],[{"id":"notice-receipt","tool":"notice.v1"}])
                self.assertEqual(executable.call_count,1)
            with self.assertRaisesRegex(ValueError,"earlier installed observation"):
                batch_scenario.prepare([{**steps[1],"arguments":{"left":"a","right":"a"}}],
                    ["matches"],actions,{tool:utility})

    def test_disposable_inbox_replays_a_committed_notice_and_rejects_changes(self):
        from contextlib import closing
        import sqlite3
        from unittest.mock import patch

        from callback_inbox import Inbox, SCOPE_JOB, SCOPE_TOOL
        from originating_thread import packet_id

        binding = {"host":"disposable", "app_user":"fixture-owner", "owner":"fixture-owner",
                   "thread":"fixture-inbox"}
        signed = {**binding, "job":"fixture-job", "issue":"test-issue"}
        policy = {"binding":binding, "fixture_job":"fixture-job", "public_key":"fixture.pub"}
        notice = {"issue":"test-issue", "gate":"scope-gate", "question":"Continue?",
                  "notice":packet_id("test-issue","scope-gate"), "enrollment":{"signature":"mocked"}}
        with tempfile.TemporaryDirectory() as directory, patch(
                "callback_inbox.thread.verify_enrollment", return_value=signed):
            path = Path(directory)/"inbox.sqlite"
            with closing(sqlite3.connect(path)) as db:
                first = Inbox(db, policy).store(SCOPE_JOB, SCOPE_TOOL, notice)
            with closing(sqlite3.connect(path)) as db:
                reopened = Inbox(db, policy)
                self.assertEqual(reopened.store(SCOPE_JOB, SCOPE_TOOL, notice), first)
                for change in ({"issue":"neighbor"}, {"question":"Changed question"}):
                    with self.assertRaises(ValueError):
                        reopened.store(SCOPE_JOB, SCOPE_TOOL, {**notice, **change})
                self.assertEqual(db.execute("SELECT count(*) FROM notices").fetchone(), (1,))
            self.assertEqual(first, {"stored":True, "notice":notice["notice"], "destination":"fixture-inbox",
                                     "issue":"test-issue", "reference":"scope-gate"})

    def test_flow_scenario_binds_continuation_and_inbox_receipt_to_the_fixture(self):
        from ascin_flow import digest
        from scenario_flow import Fixture

        fixture = object.__new__(Fixture)
        fixture.issue, fixture.job = "test-issue", "test-job"
        fixture.owner = Mock()
        reader = Mock()
        fixture.policy = {"answer":"Continue on disposable.", "core":"http://127.0.0.1:1", "observer_file":"reader",
            "originating_thread":{"thread":"test-thread"},
            "notices":{"scope":{"transport":"inbox","job":"relay","topic":"owner-scope","sender":"relay-sender",
                "reference_field":"gate","subscription":"owner-scope","tool":"scope-notice.v1"}}}
        fixture.request = {"arguments":{"gate":"gate-one"}}
        gate = {"issue":fixture.issue,"origin_job":fixture.job,"report_id":"gate-report",
                "scope_gate":{"question":"Continue?"},"continuation":None}
        fixture.owner.call.side_effect = [gate,None,{**gate,"scope_gate":None,"continuation":fixture.policy["answer"]}]
        fixture.status = Mock(return_value=({"case_sources":{"owner_decisions":[
            {"parent":"gate-one","decision_sha256":digest(fixture.policy["answer"])}]}, "steps":[
            {"receipt":{"parent":"gate-one","report_id":"resumed-report"}}]}, "status"))
        fields, evidence = fixture.continue_owner()
        self.assertTrue(fields["continued"])
        self.assertEqual(evidence, ["status","gate-report","resumed-report"])
        fixture.owner.call.side_effect = [{**gate,"issue":"neighbor"}]
        with self.assertRaisesRegex(ValueError,"outside the enrolled fixture"):
            fixture.continue_owner()

        fixture.request["arguments"] = {"kind":"scope","reference":"gate-one"}
        packet = {"topic":"owner-scope","body":{"issue":fixture.issue,"gate":"gate-one"},
                  "id":"notice-one","position":4}
        delivery = {"state":"succeeded","job":{"id":"relay"},"tool":"scope-notice.v1",
                    "result":{"notice":"notice-one","destination":"test-thread","stored":True,
                              "issue":"test-issue","reference":"gate-one"}}
        with patch("scenario_flow.Client", return_value=reader), patch.object(Path, "read_text", return_value="fixture"):
            reader.call.side_effect = [[packet], delivery]
            self.assertEqual(fixture.notice(), ({"delivered":True,"notice":"notice-one"},
                                                ["cb-"+digest(["owner-scope",4])[:56]]))
            reader.call.side_effect = [[packet], {**delivery,"result":{**delivery["result"],"destination":"neighbor"}}]
            with self.assertRaisesRegex(ValueError,"intended destination"):
                fixture.notice()

    def test_one_build_and_both_installed_acceptance_checks(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime=object.__new__(BatchTargets)
            runtime.ledger=runtime.coordinator=Path(directory)
            runtime.host=runtime.ledger/"disposable"
            runtime.native=Mock()
            runtime.native.hosts={"disposable":runtime.host,"production":runtime.coordinator}
            artifact,source,membership="a"*64,"b"*40,"c"*64
            members=[{"issue":name,"publication":{"check":name+"-review"}} for name in ("first","second")]
            approved = [{"check":"first-original","regression":{"invocation":"original","sha256":"1"*64,"size":10}},
                        {"check":"first-supplemental","regression":{"invocation":"supplemental","sha256":"2"*64,"size":12}}]
            members[0]["source_regressions"] = approved
            probes=[{"path":"/hub","method":"GET","field":["release"],"equals":"{release}"}]
            runtime.policy={"probes":{"first":probes,"second":probes},"combined_probes":probes}
            previous={"release":"production-base","schema_version":35}
            disposable={"release":"disposable-base","schema_version":35}
            installed={"release":"disposable-batch","schema_version":35,"commit":source,
                       "artifact_sha256":artifact,"generation":4}
            api=Mock()
            api.call.return_value={"release":"disposable-batch"}
            runtime.current=Mock(return_value=(api,disposable))
            runtime.install=Mock(return_value=installed)
            runtime.open=Mock(return_value={"source_commits":{"coordination-source":source}})
            runtime.snapshot=Mock(return_value=None)
            runtime.core=Mock()
            runtime.core.call.return_value={"result":{"regression":{"invocation":"regression"}}}
            (runtime.coordinator/"journal.json").write_text('{"selected":{"dataset_id":"current"}}')
            calls=[]
            def tool(ident,job,name,inputs=None):
                calls.append((name,inputs))
                result={"id":ident,"artifact_sha256":artifact,"result":{
                    "passed":True,"base":source,"artifact_sha256":artifact}}
                if name=="case.check.v1":
                    result["result"]["regression"] = inputs["regression"]
                if name=="migration.rehearse.v1":
                    result["result"]["migration"]={"from_schema":35,"to_schema":35,"applied_migrations":[]}
                if name=="release.stage.v1":
                    result["result"].update({"publication":inputs["publication"],"manifest_sha256":"d"*64})
                return result
            runtime.reusable=tool
            batch={"id":"test-attempt","proof":{"previous":previous,"compose":{"id":"combine"},"migrator":{"outcome":{
                "detail":json.dumps({"schema_version":35,"paths":{},"intent":"same schema"})}}}}
            inputs={"source":source,"membership_sha256":membership,"members":members}
            prepared=runtime.prepare("prepare",inputs,batch)
            self.assertEqual(runtime.prepare("prepare",inputs,batch),prepared)
            self.assertEqual(sum(tool=="coordination.build.v1" for tool, _ in calls),1)
            self.assertEqual(sum(tool=="case.check.v1" for tool, _ in calls),4)
            releases=[data for tool,data in calls if tool=="release.publish.v1"]
            self.assertEqual([release["previous_release"] for release in releases],
                             ["production-base","disposable-base"])
            self.assertEqual(releases[0]["build"],releases[1]["build"])
            batch["proof"]["prepare"]={"id":"prepare","result":prepared}
            runtime.current.return_value=(api,installed)
            arguments={**inputs,"deployment":"prepare","artifact_sha256":artifact}
            verified=runtime.verify("verify",arguments,batch)
            self.assertEqual(verified["artifact_sha256"],artifact)
            self.assertTrue(all(status["passed"] for status in verified["member_results"].values()))
            reruns = verified["member_results"]["first"]["source_regressions"]
            self.assertEqual([{key:value for key,value in item.items() if key != "rerun"} for item in reruns], approved)
            self.assertTrue(all(item["rerun"] for item in reruns))

            launchers = {"disposable":"disposable-launcher","production":"production-launcher"}
            reviewed = {"disposable":disposable,"schema_version":35,"migration_paths":{},
                        "flow_runtime":None,"recipes":{"combined":{},"members":{}},
                        "launchers":launchers,"runner_policy_sha256":"policy-digest"}
            runtime.readiness = Mock(return_value=reviewed)
            runtime.launcher_for = Mock(return_value=launchers["disposable"])
            reviewed_batch = {**batch,"id":"reviewed-attempt","request":{"workflow_version":2},
                "proof":{**batch["proof"],"disposable-readiness":{
                    "id":"ready","result":{**reviewed,"batch":"reviewed-attempt"}}}}
            self.assertEqual(runtime.prepare("reviewed-prepare",inputs,reviewed_batch)["selected"],installed)
            reviewed_plan = json.loads(runtime.plan_path(reviewed_batch).read_text())
            self.assertEqual(reviewed_plan["launchers"],launchers)
            self.assertEqual(reviewed_plan["recipes"],reviewed["recipes"])
            self.assertEqual(
                [{key:value for key,value in item.items() if key != "rerun"}
                 for item in reviewed_plan["source_regressions"]["first"]], approved)
            self.assertEqual(api.call.call_count,3)
            runtime.current.return_value=(api,{**installed,"generation":5})
            with self.assertRaises(ValueError):
                runtime.verify("verify",arguments,batch)

    def test_staging_plan_and_promotion_are_pinned_to_one_result(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime=object.__new__(BatchTargets)
            runtime.ledger=runtime.host=Path(directory)
            runtime.git=Mock()
            runtime.core=Mock()
            runtime.core.call.return_value=[]
            runtime.install=Mock(return_value={"generation":12})
            source="a"*40
            artifact="b"*64
            release={"release_id":"candidate","manifest_sha256":"c"*64}
            baseline={"generation":11}
            stage={"publication":"candidate","manifest_sha256":"c"*64,"artifact_sha256":artifact}
            runtime.git.head.return_value=source
            request={"source":source,"expected_generation":11,"previous":baseline,"artifact_sha256":artifact,
                     "disposable_verification":"verified","git_publication":"published"}
            batch={"id":"test-attempt","proof":{"publish":{"id":"published","result":{"new":source,
                   "artifact_sha256":artifact,"disposable_verification":"verified","release":release}}}}
            plan={"source":source,"targets":{"production":{"stage":stage,"baseline":baseline}}}
            write_once(runtime.plan_path(batch),plan)
            write_once(runtime.plan_path(batch),plan)
            with self.assertRaises(ValueError):
                write_once(runtime.plan_path(batch),{**plan,"source":"d"*40})
            (runtime.host/"journal.json").write_text('{"transactions":{}}')
            with self.assertRaises(ValueError):
                runtime.promote("install",{**request,"git_publication":"unpublished"},batch)
            runtime.install.assert_not_called()
            self.assertEqual(runtime.promote("install",request,batch),{"selected":{"generation":12}})
            runtime.install.assert_called_once_with("install",stage,baseline)
            runtime.git.head.return_value="d"*40
            with self.assertRaises(ValueError):
                runtime.promote("install",request,batch)


if __name__=="__main__":
    # git_pin takes the binary argument. unittest has no need to parse it.
    unittest.main(argv=[sys.argv[0]])
