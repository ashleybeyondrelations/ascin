"""Isolated broker/fixture readiness checks; no installed services or credentials."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"flow"))
from acceptance_program import FixtureBroker, validate_requirements
from disposable_setup import program_policy
from scenario_flow import fixture_issue
from runtime_probe import probe


class DisposablePrograms(unittest.TestCase):
    def setUp(self):
        self.binding = {"batch":"batch-one", "issue":"member-one", "target":{
            "generation":22, "release":"test-new"}, "recipe":"reviewed-recipe", "hub":"disposable"}
        self.issue = fixture_issue({**self.binding,"combined_recipe":self.binding["recipe"]})

    def test_enrolled_drivers_run_from_the_package_with_scope_and_arguments_intact(self):
        import subprocess
        from runtime_install import enrolled_command
        with tempfile.TemporaryDirectory() as directory:
            program = Path(directory)/"scenario.py"
            program.write_text("import sys\nprint(sys.argv[1])\n")
            program.chmod(0o600)
            self.assertEqual(subprocess.check_output([*enrolled_command(str(program)), "bound-config"],
                                                     text=True).strip(), "bound-config")
            # An executable with its own interpreter keeps that calling convention.
            program.write_text("#!/bin/sh\nprintf '%s' \"$1\"\n")
            program.chmod(0o700)
            self.assertEqual(subprocess.check_output([*enrolled_command(str(program)), "custom"],
                                                     text=True), "custom")

    def test_fixture_broker_preserves_distinct_steps_and_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/"token").write_text("private-owner")
            policy = {"core":"http://127.0.0.1:5000", "hub":"disposable", "fixture_job":"fixture-job",
                      "credential_file":str(root/"token"), "state":str(root)}
            (root/"fixture.json").write_text(json.dumps(policy))
            actor = Mock()
            actor.call.return_value = {"hub":"disposable", "generation":22, "release":"test-new", "draining":False}
            broker = FixtureBroker(Mock(url=policy["core"]), {"hub":"disposable", "fixture":{
                "configuration":str(root/"fixture.json"), "actions":["flow-stage"]}},
                self.binding, root, None)
            def receipt(_actor, ident, job, tool, inputs):
                return {"id":ident,"result":{"id":self.issue,"state":"waiting","steps":[{
                    "stage":"Scoper","receipt":{"report_id":"report-one","report":{"outcome":"scoped"}}}]}}
            with patch("scenario_flow.Client",return_value=actor), patch("scenario_flow.operation_receipt",side_effect=receipt), patch("time.time",return_value=100):
                results = [broker.execute("request-"+step, {"id":step,"operation":"fixture", "action":"flow-stage",
                    "arguments":{"stage":"Scoper","outcome":"scoped"}}) for step in ("first","second","first")]
            self.assertNotEqual(results[0]["receipts"][0], results[1]["receipts"][0])
            self.assertEqual(results[0],results[2])

    def test_named_routes_cover_retained_programs(self):
        policy = program_policy(Path("/private/keys"), "disposable", Path("/private/fixture"))
        retained = Path(__file__).resolve().parents[1]/".ascin/retained/rehearsals/phase3-2026-12-03-two-case/combined-recipe.json"
        declarations = json.loads(retained.read_text())["program_requirements"] if retained.is_file() else {
            "minimum":[{"operation":"request","identity":"owner","method":"GET","route":"fixture-status-receipt"},
                       {"operation":"request","identity":"acceptance","method":"GET","route":"acceptance-inbox"}]}
        for requirements in declarations.values():
            self.assertEqual(validate_requirements(requirements,policy,{},{}),requirements)

    def test_case_routes_hide_other_cases_and_allow_scoped_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/"disposable-callback-owner").write_text("owner")
            (root/"flow-disposable-acceptance").write_text("acceptance")
            policy = program_policy(root,"disposable",root)
            # Use the actual enrolled file path without depending on participant spelling.
            Path(policy["identities"]["acceptance"]["credential_file"]).write_text("acceptance")
            broker = FixtureBroker(Mock(url="http://127.0.0.1:5000"),policy,self.binding,root,None)
            actor = Mock()
            request = {"id":"read","operation":"request","identity":"owner","method":"GET",
                       "path":"/invocations/scenario-status-"+"a"*40}
            with patch("acceptance_program.Client",return_value=actor):
                actor.call.return_value = {"tool":"flow.status.v1","result":{"id":self.issue}}
                self.assertEqual(broker.execute("r",request)["status"],200)
                self.assertEqual(broker.execute("r",request)["status"],200)
                actor.call.return_value["result"]["id"] = "another-case"
                self.assertEqual(broker.execute("r",request),{"status":403,"body":"outside fixture case"})
                request.update(identity="acceptance",path=policy["identities"]["acceptance"]["routes"][1]["path"].split("(?:")[0])
                actor.call.return_value = [{"body":{"issue":self.issue}}, {"body":{"issue":"other"}}]
                self.assertEqual(broker.execute("r",request)["body"],[{"body":{"issue":self.issue}}])

    def test_real_core_inbox_scopes_case_and_rejects_unrelated_identity(self):
        from git_pin import fixture_repository, hub, PROJECT, HUB
        from ascin_flow import Client
        from enroll import enroll
        import hashlib
        if not HUB.is_file():
            self.skipTest("build the isolated Core executable first")
        class Admin:
            def __init__(self, api):
                self.api, self.url = api, api.url
            def call(self, method, path, body=None):
                return self.api(path, (body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with hub(fixture_repository(root/"repo"), root/"core") as api:
                keys = root/"keys"
                enroll(api.url, keys, json.loads((PROJECT/"flow/patch-maintenance.json").read_text()), admin=Admin(api))
                owner = Client(api.url, (keys/"flow-route").read_text().strip())
                owner.call("PUT", "/jobs/fixture-inbox", {"job_type":"ascin.monitor.v1", "receiver":"flow"})
                for ident, issue in (("mine", self.issue), ("other-case", "private-case")):
                    owner.call("PUT", "/jobs/fixture-inbox/messages/"+ident,
                               {"topic":"fixture.notice", "body":{"issue":issue,"secret":ident}})
                unrelated = "test-unrelated-inbox"
                api("/participants/unrelated-reader", {"receiver":"flow","role":"monitor.v1",
                    "token_sha256":hashlib.sha256(unrelated.encode()).hexdigest()})
                (keys/"unrelated").write_text(unrelated)
                route = {"name":"acceptance-inbox","method":"GET", "path":"/jobs/fixture-inbox/messages",
                         "fixture_case":True}
                policy = {"identities":{ident:{"credential_file":str(keys/file), "routes":[route]}
                          for ident,file in (("acceptance","flow-route"),("other","unrelated"))}}
                broker = FixtureBroker(Mock(url=api.url),policy,self.binding,root,None)
                request = {"id":"notice","operation":"request","identity":"acceptance","method":"GET",
                           "path":"/jobs/fixture-inbox/messages"}
                first = broker.execute("notice",request)
                self.assertEqual(first["status"],200)
                self.assertEqual([m["body"]["secret"] for m in first["body"]],["mine"])
                self.assertEqual(broker.execute("notice",request),first)
                request["identity"] = "other"
                self.assertEqual(broker.execute("notice",request)["status"],403)

    def test_nested_start_holds_before_submitting_child_when_unavailable(self):
        from scenario_flow import Fixture
        fixture = object.__new__(Fixture)
        fixture.policy = {"nested_flow":"/private/nested.json","core":"http://127.0.0.1:5000","hub":"fixture-hub"}
        fixture.request = {"target":{"generation":2,"release":"release-new"}}
        fixture.owner = Mock()
        with patch("nested_fixture.NestedFixture") as selected:
            nested = selected.return_value
            nested.core = fixture.policy["core"]
            nested.profile = {"hub":"fixture-hub"}
            nested.ready.side_effect = TimeoutError("native unavailable")
            with self.assertRaisesRegex(TimeoutError,"native unavailable"):
                fixture.start()
            nested.ready.side_effect = None
            nested.ready.return_value = {"generation":1,"release":"release-old"}
            with self.assertRaisesRegex(ValueError,"different fixture revision"):
                fixture.start()
        fixture.owner.call.assert_not_called()

    def test_runtime_probe_rejects_stale_effective_flow_health(self):
        binding = {"hub":"hub-one","generation":22,"release":"release-new", "component":"c"*64,"source":"s"*40}
        core = Mock()
        core.call.return_value = binding
        policy = {"runtime":{"root":"/private/runtime","unit":"fixture.service"}}
        with patch("runtime_install.Installer") as installer:
            installer.return_value.observe.return_value = None
            with self.assertRaisesRegex(TimeoutError,"exact effective Flow runtime"):
                probe(core,policy,binding)
            installer.return_value.observe.assert_called_once_with(binding["component"],22)
            installer.return_value.observe.return_value = {"source":"old-source"}
            with self.assertRaisesRegex(TimeoutError,"exact effective Flow runtime"):
                probe(core,policy,binding)
        self.assertEqual(core.call.call_count,2)

    def test_runtime_probe_rejects_wrong_release_and_generation(self):
        core = Mock()
        binding = {"hub":"hub-one","generation":22,"release":"release-new"}
        for current in ({**binding,"generation":21}, {**binding,"release":"release-old"}):
            core.call.return_value = current
            with self.assertRaisesRegex(ValueError,"different installed target"):
                probe(core,{},binding)
        self.assertEqual(core.call.call_count,2)


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
