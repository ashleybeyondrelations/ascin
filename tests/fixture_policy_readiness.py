"""Frozen fixture configuration and scoped nested prerequisite regressions."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"flow"))
from acceptance_program import checked_fixture_policy, check_fixture_readiness
from ascin_flow import digest
from native_batch import BatchTargets


class FixturePolicy(unittest.TestCase):
    def test_changed_fixture_config_invalidates_reviewed_plan_before_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = root/"fixture.json"
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox","answer":"Continue"}))
            policy = {"hub":"sandbox","fixture":{"configuration":str(config),"actions":["start-flow"]}}
            frozen = checked_fixture_policy(policy)
            plan = {"program_policy_sha256":digest(frozen),"recipes":{"members":{"member":{
                "program_requirements":[{"operation":"fixture","action":"start-flow"}]}}}}
            (root/"plan.json").write_text(json.dumps(plan))
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox","answer":"Cancel"}))
            targets = object.__new__(BatchTargets)
            targets.plan_path = Mock(return_value=root/"plan.json")
            targets.program_policy = Mock(return_value=policy)
            targets.current = Mock()
            batch = {"proof":{"verify":{"id":"verified","result":{"deferred_programs":{"member":{}}}}}}
            with self.assertRaisesRegex(ValueError,"differs from the reviewed policy"):
                targets.test_program("test",{"member":"member","recipe":{},"verification":"verified"},batch)
            targets.current.assert_not_called()

    def test_mutation_after_program_start_is_rejected_by_each_fixture_operation(self):
        from acceptance_program import FixtureBroker
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = root/"fixture.json"
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox","answer":"Continue"}))
            policy = checked_fixture_policy({"hub":"sandbox","fixture":{
                "configuration":str(config),"actions":["start-flow"]}})
            broker = FixtureBroker(Mock(),policy,{},root,None)
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox","answer":"Cancel"}))
            with self.assertRaisesRegex(ValueError,"changed after readiness"):
                broker.execute("invocation",{"id":"start","operation":"fixture","action":"start-flow","arguments":{}})

    def test_fixture_owner_checks_actual_identity_and_active_grants(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            token = root/"token"
            token.write_text("private-value")
            config = root/"fixture.json"
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox", "fixture_job":"fixture-job",
                                          "credential_file":str(token)}))
            policy = {"hub":"sandbox","fixture":{"configuration":str(config)}}
            start = {"operation":"fixture","action":"start-flow"}
            requirements = [start, {"operation":"fixture","action":"flow-stage","stage":"Tester"}]
            identity = {"participant":"disposable-callback-owner","receiver":"flow","agent_roles":[{"id":"monitor.v1"}]}
            grants = [{"recipient":"disposable-callback-owner","tool":tool,"job":"fixture-job"}
                      for tool in ("flow.start.v1","flow.status.v1","flow.status.compact.v1")]
            with patch("acceptance_program.Client") as client:
                client.return_value.call.side_effect = lambda method,path: identity if path == "/registry" else grants
                check_fixture_readiness(policy,requirements)
                grants[1]["revoked_by"] = "operator"
                self.assertIsNone(check_fixture_readiness(policy,[start]))
                with self.assertRaisesRegex(ValueError,"owner grant is unavailable"):
                    check_fixture_readiness(policy,requirements)
                identity["participant"] = "another-participant"
                with self.assertRaisesRegex(ValueError,"wrong Core identity"):
                    check_fixture_readiness(policy,requirements)

    def test_installed_stage_and_notice_kind_are_scoped_without_needing_their_results(self):
        from acceptance_program import require_operation
        from installed_checks import program_requirements
        stage = {"operation":"fixture","action":"flow-stage","stage":"Acceptor"}
        notice = {"operation":"fixture","action":"owner-notice","kind":"scope"}
        requirements = program_requirements([stage, notice])
        require_operation(requirements, {"operation":"fixture", "action":"flow-stage", "arguments":{"stage":"Acceptor"}})
        with self.assertRaisesRegex(ValueError, "outside the declared"):
            require_operation(requirements, {"operation":"fixture", "action":"owner-notice", "arguments":{"kind":"acceptance"}})
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/"fixture.json"
            owner = Path(directory)/"owner"
            owner.write_text("fixture-credential")
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox","credential_file":str(owner),
                "notices":{"scope":{"credential_file":"scope-reader"},"acceptance":{"credential_file":"other-reader"}}}))
            policy = {"hub":"sandbox","fixture":{"configuration":str(config)}}
            with self.assertRaisesRegex(ValueError, "compiler and delivery target"):
                check_fixture_readiness(policy,[{"operation":"fixture","action":"start-flow"}, stage])
            with patch("acceptance_program.Client") as client, patch("acceptance_program.check_inbox_reader") as probe:
                client.return_value.call.return_value = {"participant":"disposable-callback-owner","receiver":"flow",
                                                         "agent_roles":[{"id":"monitor.v1"}]}
                check_fixture_readiness(policy,[notice])
                self.assertEqual([call.args[1:] for call in probe.call_args_list], [("scope","scope-reader")])

    def test_nested_effective_profile_is_in_reviewed_digest_without_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/"fixture.json"
            config.write_text(json.dumps({"hub":"sandbox","nested_flow":"/private/nested.json",
                                          "credential_file":"/private/owner-token"}))
            policy = {"fixture":{"configuration":str(config)}}
            with patch("nested_fixture.NestedFixture") as nested:
                nested.return_value.fingerprint.return_value = "first-effective-policy"
                first = checked_fixture_policy(policy)
                nested.return_value.fingerprint.return_value = "changed-effective-policy"
                second = checked_fixture_policy(policy)
            self.assertNotEqual(digest(first),digest(second))
            self.assertNotIn("owner-token",json.dumps(first))
            self.assertEqual(first["fixture"]["nested_profile_sha256"],"first-effective-policy")

    def test_start_readiness_checks_nested_service_without_enrollment(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/"fixture.json"
            config.write_text(json.dumps({"core":"http://127.0.0.1:5000","hub":"sandbox",
                                          "nested_flow":"/private/nested.json"}))
            policy = {"hub":"sandbox","fixture":{"configuration":str(config)}}
            with patch("nested_fixture.NestedFixture") as nested, patch("acceptance_program.Client") as actor:
                selected = nested.return_value
                selected.core = "http://127.0.0.1:5000"
                selected.profile = {"hub":"sandbox"}
                selected.ready.side_effect = TimeoutError("offline selected receiver")
                with self.assertRaisesRegex(TimeoutError,"offline selected receiver"):
                    check_fixture_readiness(policy,[{"operation":"fixture","action":"start-flow"}])
                selected.ready.assert_called_once_with()
                selected.reconcile.assert_not_called()
                actor.assert_not_called()

    def test_notice_and_status_snapshots_do_not_open_unrelated_nested_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/"fixture.json"
            config.write_text(json.dumps({"nested_flow":"/missing/unrelated-profile"}))
            policy = {"fixture":{"configuration":str(config)}}
            for action in ("owner-notice", "flow-stage"):
                snapshot = checked_fixture_policy(policy,[{"operation":"fixture","action":action}])
                self.assertNotIn("nested_profile_sha256",snapshot["fixture"])
            with self.assertRaises(FileNotFoundError):
                checked_fixture_policy(policy,[{"operation":"fixture","action":"start-flow"}])

    def test_existing_fully_pinned_notice_plan_keeps_exact_reviewed_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = root/"fixture.json"
            configuration = {"nested_flow":"/private/existing-profile","answer":"Continue"}
            config.write_text(json.dumps(configuration))
            policy = {"fixture":{"configuration":str(config)}}
            requirements = [{"operation":"fixture","action":"owner-notice"}]
            with patch("nested_fixture.NestedFixture") as nested:
                nested.return_value.fingerprint.return_value = "original-nested-policy"
                original = checked_fixture_policy(policy)
                plan = {"program_policy_sha256":digest(original),"recipes":{"members":{"member":{
                    "program_requirements":requirements}}}}
                (root/"plan.json").write_text(json.dumps(plan))
                targets = object.__new__(BatchTargets)
                targets.plan_path = Mock(return_value=root/"plan.json")
                targets.program_policy = Mock(return_value=policy)
                targets.host = targets.ledger = root
                targets.current = Mock(side_effect=RuntimeError("exact old policy verified"))
                batch = {"id":"batch","proof":{"verify":{"id":"verified","result":{"deferred_programs":{"member":{}}}},
                                  "prepare":{"id":"prepared","result":{"selected":{}}}}}
                inputs = {"member":"member","recipe":{},"verification":"verified"}
                with self.assertRaisesRegex(RuntimeError,"exact old policy verified"):
                    targets.test_program("test",inputs,batch)
                targets.current.assert_called_once()
                configuration["answer"] = "Cancel"
                config.write_text(json.dumps(configuration))
                with self.assertRaisesRegex(ValueError,"differs from the reviewed policy"):
                    targets.test_program("test",inputs,batch)
                targets.current.assert_called_once()

    def test_literal_secrets_are_rejected_from_reviewed_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory)/"fixture.json"
            config.write_text(json.dumps({"token":"must-not-enter-evidence"}))
            with self.assertRaisesRegex(ValueError,"reference credentials"):
                checked_fixture_policy({"fixture":{"configuration":str(config)}})


if __name__ == "__main__":
    unittest.main()
