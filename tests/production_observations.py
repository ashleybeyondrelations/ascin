"""Reviewed production observations remain bounded and release-scoped."""
import copy
from contextlib import closing
import hashlib
import json
import sqlite3
import tempfile
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"flow"))
from native_batch import BatchTargets, ProductionObservations
from native_receiver import NativeTargets, cycle


class TestProductionObservations(unittest.TestCase):
    def setUp(self):
        self.target = object.__new__(BatchTargets)
        self.target.policy = {"production_observation_reads":{"/usage":[["paused"]]}}
        self.members = [{"issue":"arbitrary-issue"}]
        self.baseline = {"release":"before", "generation":4}
        self.declarations = {"arbitrary-issue":[{"method":"GET","path":"/usage","field":["paused"],"equals":True}]}

    def enrollment(self):
        return self.target.enroll_production_observations(self.declarations,self.members,self.baseline)

    def test_frozen_enrollment_replays_and_proves_exact_release(self):
        enrollment = self.enrollment()
        batch = {"members":self.members,"proof":{"previous":self.baseline,"disposable-readiness":{"result":{"production_observations":enrollment}}}}
        probes = self.target.production_requests({"production_observations":copy.deepcopy(enrollment)},batch)
        api = Mock()
        api.call.return_value = {"paused":True}
        selected = {"release":"after","commit":"candidate","artifact_sha256":"artifact","generation":5}
        result = self.target.production_checks(api,self.members,selected,probes,approved=True)
        self.assertTrue(result["arbitrary-issue"]["passed"])
        self.assertEqual(result["arbitrary-issue"]["selected"],selected)
        api.call.assert_called_once_with("GET","/usage")
        self.target.policy["production_observation_reads"] = {}
        with self.assertRaises(ValueError):
            self.target.production_requests({"production_observations":enrollment},batch)

    def test_missing_unbounded_write_and_identity_only_evidence_fail_closed(self):
        for declarations in ({}, {"arbitrary-issue":[]}, {"other":self.declarations["arbitrary-issue"]}):
            with self.subTest(declarations=declarations), self.assertRaises(ValueError):
                self.target.enroll_production_observations(declarations,self.members,self.baseline)
        for changes in ({"method":"POST"},{"path":"/hub"},{"path":"/unapproved"},{"field":["owner"]}):
            declarations = copy.deepcopy(self.declarations)
            declarations["arbitrary-issue"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.target.enroll_production_observations(declarations,self.members,self.baseline)

    def test_changed_baseline_or_unreviewed_declaration_blocks(self):
        enrollment = self.enrollment()
        batch = {"members":self.members,"proof":{"previous":self.baseline,"disposable-readiness":{"result":{"production_observations":enrollment}}}}
        for field,value in (("baseline",{"release":"different"}), ("members",{})):
            changed = copy.deepcopy(enrollment)
            changed[field] = value
            with self.assertRaises(ValueError):
                self.target.production_requests({"production_observations":changed},batch)

    def test_real_readiness_prepare_replay_and_production_publication_bridge(self):
        from ascin_flow import encode
        import installed_checks
        with tempfile.TemporaryDirectory() as directory:
            target = self.target
            target.ledger = target.coordinator = target.host = Path(directory)
            target.side = "disposable"
            target.native = Mock()
            target.native.hosts = {"production":target.host,"disposable":target.host}
            target.native.disposable.installed_reads = {}
            target.core = Mock()
            target.core.call.return_value = {"result":{"regression":{"invocation":"regression"}}}
            target.open = Mock(return_value={"source_commits":{"coordination-source":"candidate"}})
            target.snapshot = Mock(return_value=None)
            target.launcher_for = Mock(return_value="reviewed-launcher")
            previous = {"release":"before","schema_version":42,"deployment":"baseline","generation":4}
            disposable = {"release":"scratch","schema_version":42}
            target.target_inputs = Mock(return_value=(disposable,42,{}))
            member = {"issue":"arbitrary-issue","disposable_verification":"individual", "publication":{"check":"review"}}
            neighbor = {**member,"issue":"neighbor-issue","disposable_verification":"neighbor-verification"}
            members = [member,neighbor]
            other_read = {**self.declarations[member["issue"]][0],"path":"/neighbor-usage","equals":False}
            declarations = {**self.declarations,neighbor["issue"]:[other_read]}
            target.policy["probes"] = declarations
            target.policy["production_observation_reads"]["/neighbor-usage"] = [["paused"]]
            recipe = {"schema":installed_checks.SCHEMA,"steps":[{"id":"identity","operation":"hub.field.v1","field":"generation","equals":4}],
                      "production_observations":declarations}
            raw = encode(recipe).encode()
            target.native.read_probe_artifact.return_value = raw
            batch = {"id":"arbitrary-batch","members":members,"request":{"workflow_version":2,"batch_job":"job"},"proof":{
                "previous":previous,"compose":{"id":"compose"},"plan_checks":{"recipe":{
                    "invocation":"recipe","sha256":hashlib.sha256(raw).hexdigest(),"size":len(raw)}}}}
            inputs = {"source":"candidate","membership_sha256":"membership","members":members}
            ready = target.readiness("readiness",inputs,batch)
            batch["proof"]["disposable-readiness"] = {"id":"readiness","result":{**ready,"batch":batch["id"]}}
            artifact = "a"*64
            def tool(ident,job,name,arguments=None):
                result = {"passed":True,"base":"candidate","artifact_sha256":artifact}
                if name == "migration.rehearse.v1":
                    result["migration"] = {"from_schema":42,"to_schema":42,"applied_migrations":[]}
                if name == "release.stage.v1":
                    result.update(publication=arguments["publication"],manifest_sha256="b"*64)
                return {"id":ident,"artifact_sha256":artifact,"result":result}
            target.reusable = tool
            (target.coordinator/"journal.json").write_text('{"selected":{"dataset_id":"current"}}')
            selected = {"release":"after","commit":"candidate","artifact_sha256":artifact,"generation":5}
            target.install = Mock(return_value=selected)
            target.prepare("prepare",inputs,batch)
            stored = json.loads(target.plan_path(batch).read_text())
            self.assertEqual(stored["production_observations"],ready["production_observations"])
            self.assertEqual(target.prepare("prepare",inputs,batch)["selected"],selected)
            # Production uses the retained approved declaration, without an issue policy entry.
            target.side = "production"
            target.git = Mock()
            target.git.head.return_value = "main"
            target.git.git.return_value = ""
            api = Mock()
            api.call.side_effect = lambda method,path: {"paused":path == "/usage"}
            target.current = Mock(return_value=(api,previous))
            stage = stored["targets"]["production"]["stage"]
            batch["proof"]["verify"] = {"id":"verify","result":{"artifact_sha256":artifact,"release":{"release_id":stage["publication"]}}}
            publication = target.generation("publication",{"phase":"publication-readiness","expected_main":"main"},batch)
            self.assertTrue(publication["member_checks"][member["issue"]]["passed"])
            batch.update(stage="observe")
            batch["proof"]["promote"] = {"id":"promote","result":{"selected":selected}}
            batch["proof"]["publication-readiness"] = {"result":publication}
            target.current.return_value = (api,selected)
            target.confirmed = Mock(return_value={})
            target.core.call.return_value = batch
            work = {"id":"observe","attempt":"claim","tool":"maintenance.batch-generation.v1",
                    "input":{"batch":"arbitrary-batch","phase":"observe"}}
            receiver = Mock()
            receiver.call.side_effect = [work, TimeoutError("lost outcome reply"), work, None]
            native = object.__new__(NativeTargets)
            native.batch = target
            with closing(sqlite3.connect(":memory:")) as db:
                db.execute("CREATE TABLE deliveries(id TEXT,attempt TEXT,outcome TEXT)")
                target.observations = ProductionObservations(db)
                with self.assertRaises(TimeoutError):
                    cycle(db,receiver,native)
                outcome = receiver.call.call_args.args[-1]["outcome"]
                self.assertNotIn("error",outcome,outcome)
                result = outcome["member_checks"][member["issue"]]
                self.assertEqual(result["selected"],selected)
                self.assertEqual(result["observations"][0]["observed"],True)
                self.assertIn("registration",result["observations"][0])
                other_result = outcome["member_checks"][neighbor["issue"]]
                self.assertIs(other_result["observations"][0]["observed"],False)
                self.assertNotEqual(other_result["observations"][0]["registration"],
                                    result["observations"][0]["registration"])
                self.assertEqual(db.execute("SELECT count(*) FROM production_observations").fetchone()[0],0)
                cycle(db,receiver,native)
                self.assertEqual(receiver.call.call_args.args[-1]["outcome"],outcome)
                self.assertEqual([call.args for call in api.call.call_args_list],
                                 [("GET","/usage"),("GET","/neighbor-usage")])

    def test_receipt_survives_receiver_restart_and_expires_abandoned_registrations(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory)/"receiver.sqlite"
            probe = self.declarations["arbitrary-issue"][0]
            selected = {"release":"promoted","generation":5}
            with closing(sqlite3.connect(store)) as db:
                registry = ProductionObservations(db)
                api = Mock()
                def answer(method, path):
                    live = db.execute("SELECT count(*) FROM production_observations WHERE receipt IS NULL").fetchone()
                    self.assertEqual(live,(1,))
                    self.assertEqual((method,path),("GET","/usage"))
                    return {"paused":True,"unrelated":"private"}
                api.call.side_effect = answer
                saved = registry.observe(api,"observe","batch","arbitrary-issue",0,selected,probe,True)
                self.assertNotIn("unrelated",json.dumps(saved))
                self.assertEqual(db.execute("SELECT count(*) FROM production_observations WHERE receipt IS NULL").fetchone(),(0,))
                with db:
                    db.execute("UPDATE production_observations SET expires=0")
                    db.execute("INSERT INTO production_observations VALUES ('lost','other','abandoned','{}',0,NULL)")
            with closing(sqlite3.connect(store)) as db:
                registry = ProductionObservations(db)
                core = Mock()
                core.call.return_value = {"stage":"observe"}
                registry.reclaim(core)
                self.assertEqual(db.execute("SELECT count(*) FROM production_observations").fetchone(),(1,))
                self.assertEqual(registry.observe(api,"observe","batch","arbitrary-issue",0,selected,probe,True),saved)
                with self.assertRaisesRegex(ValueError,"differs from its retained registration"):
                    registry.observe(api,"observe","batch","arbitrary-issue",0,{**selected,"generation":6},probe,True)
                api.call.assert_called_once()
                core.call.return_value = {"stage":"recovered"}
                registry.reclaim(core)
                self.assertEqual(db.execute("SELECT count(*) FROM production_observations").fetchone(),(0,))

    def test_failed_read_releases_registration_and_failed_assertion_keeps_receipt(self):
        read = self.declarations["arbitrary-issue"][0]
        selected = {"release":"promoted","generation":5}
        with closing(sqlite3.connect(":memory:")) as db:
            registry = ProductionObservations(db)
            api = Mock()
            api.call.side_effect = TimeoutError("request timed out")
            with self.assertRaises(TimeoutError):
                registry.observe(api,"observe","batch","arbitrary-issue",0,selected,read,True)
            self.assertEqual(db.execute("SELECT count(*) FROM production_observations").fetchone(),(0,))
            api.call.side_effect = None
            api.call.return_value = {"paused":1}
            observed = registry.observe(api,"observe","batch","arbitrary-issue",0,selected,read,True)
            self.assertIs(observed["passed"],False)
            self.assertEqual(registry.observe(api,"observe","batch","arbitrary-issue",0,selected,read,True),observed)
            self.assertEqual(api.call.call_count,2)

    def test_rehearsal_enrolls_one_shared_read_catalog_on_both_receivers(self):
        from rehearsal_setup import Rehearsal, RECEIVERS
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as directory:
            setup = object.__new__(Rehearsal)
            setup.root = Path(directory)
            setup.hosts = {"production":setup.root/"production","disposable":setup.root/"disposable"}
            setup.remote = setup.root/"remote"
            setup.production_observation_reads = self.target.policy["production_observation_reads"]
            for side in RECEIVERS:
                args = SimpleNamespace(receiver=RECEIVERS[side],batch_side=side,state=setup.root/"state",
                                       approvals=setup.root/"approvals",batch_ledger=setup.root/"ledger")
                policy = {"canonical_remote":str(setup.remote),"signing_key":str(setup.root/"signing")}
                setup.validate_receiver(args,setup.hosts,policy,None)
                self.assertEqual(policy["production_observation_reads"],setup.production_observation_reads)
                policy["production_observation_reads"] = {}
                with self.assertRaisesRegex(ValueError,"shared rehearsal catalog"):
                    setup.validate_receiver(args,setup.hosts,policy,None)

    def test_legacy_policy_digest_and_missing_observation_remain_compatible(self):
        from ascin_flow import digest
        self.target.policy = {"production_probes":self.declarations}
        self.assertEqual(self.target.production_policy_digest(),digest(self.declarations))
        self.assertEqual(self.target.production_requests({},{}),self.declarations)
        selected = {"release":"after","commit":"candidate","artifact_sha256":"artifact","generation":5}
        result = self.target.production_checks(Mock(),self.members,selected,{},approved=True)
        self.assertEqual(result["arbitrary-issue"]["status"],"blocked")


if __name__ == "__main__":
    unittest.main()
