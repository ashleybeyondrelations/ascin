"""Read-only scoped inbox prerequisites; no packet is needed or exposed."""
import copy
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from git_pin import fixture_repository, hub, PROJECT, HUB
sys.path.insert(0,str(PROJECT/"flow"))
from acceptance_program import check_fixture_readiness, checked_fixture_policy, FixtureBroker
from ascin_flow import Client, digest
from enroll import enroll


class InboxReadiness(unittest.TestCase):
    def test_declared_reader_empty_inbox_negative_identity_and_no_writes(self):
        if not HUB.is_file():
            self.skipTest("build the isolated Core executable first")
        class Admin:
            def __init__(self,api):
                self.api,self.url = api,api.url
            def call(self,method,path,body=None):
                return self.api(path,(body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with hub(fixture_repository(root/"repo"),root/"core") as api:
                enroll(api.url,root/"keys",json.loads((PROJECT/"flow/patch-maintenance.json").read_text()),admin=Admin(api))
                for name in ("acceptance-reader","scope-reader","unrelated-reader"):
                    token = name+"-private-token"
                    (root/name).write_text(token)
                    api("/participants/"+name,{"receiver":"flow","role":"monitor.v1",
                        "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
                reader = Client(api.url,(root/"acceptance-reader").read_text())
                reader.call("PUT","/jobs/acceptance-inbox",{"receiver":"flow","job_type":"ascin.monitor.v1"})
                scope_reader = Client(api.url,(root/"scope-reader").read_text())
                scope_reader.call("PUT","/jobs/scope-inbox",{"receiver":"flow","job_type":"ascin.monitor.v1"})
                configuration = {"core":api.url,"hub":"fixture-hub","notices":{
                    "acceptance":{"sender":"acceptance-reader","job":"acceptance-inbox"},
                    "scope":{"sender":"scope-reader","job":"scope-inbox"}}}
                config = root/"fixture.json"
                config.write_text(json.dumps(configuration))
                route = {"name":"acceptance-inbox","method":"GET","path":"/jobs/acceptance-inbox/messages",
                         "fixture_case":True,"readiness":{"inbox":"acceptance"}}
                negative = {key:value for key,value in route.items() if key != "readiness"}
                policy = {"hub":"fixture-hub","fixture":{"configuration":str(config)},"identities":{
                    "acceptance":{"credential_file":str(root/"acceptance-reader"),"routes":[route]},
                    "scope":{"credential_file":str(root/"missing-scope-token"),"routes":[{
                        "name":"scope-inbox","method":"GET","path":"/jobs/scope-inbox/messages",
                        "fixture_case":True,"readiness":{"inbox":"scope"}}]},
                    "other":{"credential_file":str(root/"unrelated-reader"),"routes":[negative]}}}
                requirement = [{"operation":"request","identity":"acceptance","method":"GET","route":"acceptance-inbox"}]
                def counts():
                    with sqlite3.connect(root/"core/coordination.sqlite") as db:
                        return [db.execute("SELECT count(*) FROM "+table).fetchone()[0]
                                for table in ("packets","calls","grants","participants")]
                before = counts()
                calls = []
                def observed_client(url,token):
                    actual = Client(url,token)
                    class ReadOnly:
                        def call(self,method,path,body=None):
                            calls.append((method,path))
                            self_method = actual.call
                            assert method == "GET" and body is None
                            return self_method(method,path)
                    return ReadOnly()
                with patch("acceptance_program.Client",side_effect=observed_client):
                    check_fixture_readiness(policy,requirement)  # combined readiness; empty inbox
                    check_fixture_readiness(policy,requirement)  # pre-execution recheck
                self.assertEqual(counts(),before)
                self.assertEqual(calls,[("GET","/registry"),("GET","/jobs/acceptance-inbox/messages?after=9223372036854775807")]*2)
                # A preexisting unrelated packet does not enter readiness evidence.
                reader.call("PUT","/jobs/acceptance-inbox/messages/private",{
                    "topic":"fixture.notice","body":{"issue":"unrelated-case","secret":"never-return-this"}})
                self.assertIsNone(check_fixture_readiness(policy,requirement))
                wrong = copy.deepcopy(policy)
                wrong["identities"]["acceptance"]["credential_file"] = str(root/"unrelated-reader")
                with self.assertRaisesRegex(ValueError,"wrong Core identity"):
                    check_fixture_readiness(wrong,requirement)
                wrong["identities"]["acceptance"]["credential_file"] = str(root/"missing")
                with self.assertRaises(FileNotFoundError):
                    check_fixture_readiness(wrong,requirement)
                for job in ("scope-inbox","missing-inbox"):
                    changed = copy.deepcopy(configuration)
                    changed["notices"]["acceptance"]["job"] = job
                    config.write_text(json.dumps(changed))
                    wrong_job_policy = copy.deepcopy(policy)
                    wrong_job_policy["identities"]["acceptance"]["routes"][0]["path"] = "/jobs/"+job+"/messages"
                    with self.assertRaises(HTTPError) as denied:
                        check_fixture_readiness(wrong_job_policy,requirement)
                    with self.assertRaisesRegex(ValueError,"route differs from the configured job"):
                        check_fixture_readiness(policy,requirement)
                    self.assertEqual(denied.exception.code,403)
                missing_reader = copy.deepcopy(configuration)
                del missing_reader["notices"]["acceptance"]
                config.write_text(json.dumps(missing_reader))
                with self.assertRaisesRegex(ValueError,"configured inbox reader is missing"):
                    check_fixture_readiness(policy,requirement)
                config.write_text(json.dumps(configuration))
                # Negative test identities and generic policies impose no positive
                # job-read prerequisite, even with the same enrolled route name.
                with patch("acceptance_program.Client") as actor:
                    check_fixture_readiness(policy,[{**requirement[0],"identity":"other"}])
                    generic = {"identities":{"acceptance":{"routes":[negative]}}}
                    check_fixture_readiness(generic,requirement)
                    actor.assert_not_called()
                # Existing installer policy without metadata can be rechecked.
                older = copy.deepcopy(policy)
                del older["identities"]["acceptance"]["routes"][0]["readiness"]
                self.assertIsNone(check_fixture_readiness(older,requirement))

    def test_generated_latest_routes_select_our_case_before_newer_neighbor(self):
        import callback_inbox as inbox
        import originating_thread as thread
        from disposable_setup import program_policy
        from scenario_flow import fixture_issue
        class Admin:
            def __init__(self,api):
                self.api,self.url = api,api.url
            def call(self,method,path,body=None):
                return self.api(path,(body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with hub(fixture_repository(root/"repo"),root/"core") as api:
                keys = root/"keys"
                enroll(api.url,keys,json.loads((PROJECT/"flow/patch-maintenance.json").read_text()),admin=Admin(api))
                selected = api("/hub")
                configuration = {"core":api.url,"hub":selected["hub"],"notices":{}}
                readers = {}
                for kind,sender,job in (("scope",inbox.SCOPE_SENDER,inbox.SCOPE_JOB),
                                        ("acceptance",inbox.ACCEPTANCE_SENDER,inbox.ACCEPTANCE_JOB)):
                    token = hashlib.sha256(sender.encode()).hexdigest()
                    (keys/sender).write_text(token)
                    api("/participants/"+sender,{"receiver":"flow","role":"monitor.v1",
                        "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
                    readers[kind] = Client(api.url,token)
                    readers[kind].call("PUT","/jobs/"+job,{"receiver":"flow","job_type":"ascin.monitor.v1"})
                    configuration["notices"][kind] = {"sender":sender,"job":job,"credential_file":str(keys/sender)}
                other = "disposable-test-other"
                (keys/other).write_text("unrelated-reader-credential")
                api("/participants/"+other,{"receiver":"flow","role":"monitor.v1", "token_sha256":
                    hashlib.sha256((keys/other).read_bytes()).hexdigest()})
                (root/"fixture.json").write_text(json.dumps(configuration))
                policy = program_policy(keys,selected["hub"],root)
                binding = {"batch":"batch-one","issue":"member-one","hub":selected["hub"],"recipe":{},
                           "target":{key:selected[key] for key in ("generation","release")}}
                issue = fixture_issue({**binding,"combined_recipe":binding["recipe"]})
                for kind,topic in (("scope",thread.TOPIC),("acceptance",thread.ACCEPTANCE_TOPIC)):
                    job = configuration["notices"][kind]["job"]
                    path = "/jobs/"+job+"/latest/"+topic
                    declaration = {"operation":"request","identity":kind,"method":"GET","route":kind+"-inbox-latest"}
                    check_fixture_readiness(policy,[declaration]) # no packet needed
                    for ident,case in (("mine",issue),("newer-neighbor","another-case")):
                        readers[kind].call("PUT","/jobs/"+job+"/messages/"+ident,{
                            "topic":topic,"body":{"issue":case,"secret":ident}})
                    self.assertEqual(readers[kind].call("GET",path)["body"]["secret"],"newer-neighbor")
                    broker = FixtureBroker(readers[kind],policy,binding,root,None,requirements=[declaration])
                    result = broker.execute("latest",{"id":"latest","operation":"request","identity":kind,"method":"GET","path":path})
                    self.assertEqual(result["status"],200)
                    self.assertEqual(result["body"]["id"],"mine")
                    self.assertEqual(result["body"]["body"],{"issue":issue,"secret":"mine"})
                    denied_broker = FixtureBroker(readers[kind],policy,binding,root,None)
                    for identity in ("other","acceptance" if kind == "scope" else "scope"):
                        denied = denied_broker.execute("denied",{"id":"denied","operation":"request", "identity":identity,"method":"GET","path":path})
                        self.assertEqual(denied["status"],403)
                    old_path = "/jobs/"+job+"/messages"
                    old = broker.request({"id":"old","operation":"request","identity":kind,"method":"GET","path":old_path})
                    self.assertEqual([packet["id"] for packet in old["body"]],["mine"])
                    self.assertTrue(any(route["name"] == kind+"-inbox" for route in policy["identities"][kind]["routes"]))

    def test_actual_notice_receipt_needs_only_selected_reader_and_keeps_target_case_scope(self):
        from scenario_flow import fixture_issue
        for kind in ("acceptance", "scope"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with hub(fixture_repository(root/"repo"),root/"core") as api:
                    target_token = "private-notice-receiver"*2
                    api("/connectors/notice-target/1",{"endpoint":"https://notice-fixture.invalid", "credential_ref":"fixture", "expected_site":"notice-test"})
                    api("/receivers/notice-target/credential",{"token_sha256":hashlib.sha256(target_token.encode()).hexdigest()})
                    api("/connectors/notice-target/operations/fixture.notice.v1",{"description":"Isolated notice receipt",
                        "input_schema":{"type":"object"},"output_schema":{"type":"object"}})
                    receiver = Client(api.url+"/receivers/notice-target",target_token)
                    receiver.call("PUT","/connectors/1/health",{"connected":True,"reported_site":"notice-test"})
                    api("/connectors/notice-target/1/select",{})
                    token = "private-notice-reader"
                    (root/"reader").write_text(token)
                    api("/jobs/notice-registration",{"receiver":"ascin.coordination","job_type":"ascin.development.v1"})
                    registration = api("/invocations/notice-register-role",{"job":"notice-registration","tool":"registry.register.v1","input":{
                        "kind":"scoped-role","id":"fixture-notice-role.v1","definition":{
                            "name":"Notice reader","purpose":"Observe one fixture inbox","handoff":"Return delivery evidence",
                            "receiver":"notice-target","job_type":"ascin.monitor.v1","source_set":"ascin.no-sources.v1",
                            "profile":"sol-6.1-medium.v1","completion":"fixture.notice.v1","actions":["fixture.notice.v1"]}}})
                    while registration["state"] in ("queued","running"):
                        time.sleep(.02)
                        registration = api("/invocations/notice-register-role")
                    self.assertEqual(registration["state"],"succeeded",registration)
                    api("/participants/notice-reader",{"receiver":"notice-target","role":"fixture-notice-role.v1",
                        "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
                    reader = Client(api.url,token)
                    job,subscription = "notice-inbox", "notice-subscription"
                    reader.call("PUT","/jobs/"+job,{"receiver":"notice-target","job_type":"ascin.monitor.v1"})
                    reader.call("PUT","/jobs/"+job+"/subscriptions/"+subscription,{"topic":"fixture.notice",
                        "sender":"participant:notice-reader","tool":"fixture.notice.v1","template":{"$packet":"/body"}})
                    selected = reader.call("GET","/hub")
                    binding = {"batch":"batch-one","issue":"member-one","hub":selected["hub"],"recipe":{},
                               "target":{key:selected[key] for key in ("generation","release")}}
                    issue = fixture_issue({**binding,"combined_recipe":binding["recipe"]})
                    notice = {"sender":"notice-reader","job":job,"topic":"fixture.notice","subscription":subscription,
                        "tool":"fixture.notice.v1","credential_file":str(root/"reader"),"reference_field":"reference","transport":"inbox"}
                    other = "scope" if kind == "acceptance" else "acceptance"
                    configuration = {"core":api.url,"hub":selected["hub"], "credential_file":str(root/"missing-owner"),
                        "state":str(root/"missing-state"), "nested_flow":str(root/"missing-nested-profile"),
                        "originating_thread":{"thread":"fixture-destination"},
                        "notices":{kind:notice,other:{"credential_file":str(root/"missing-other-reader"),"sender":"not-enrolled","job":"missing-job"}}}
                    config = root/"fixture.json"
                    config.write_text(json.dumps(configuration))
                    policy = {"hub":selected["hub"],"fixture":{"configuration":str(config),"actions":["owner-notice"]}}
                    typed = [{"operation":"fixture","action":"owner-notice","kind":kind}]
                    legacy = [{"operation":"fixture","action":"owner-notice"}]
                    # No owner, nested profile, fixture state/job or other notice
                    # reader is needed to observe this one selected receipt.
                    frozen = checked_fixture_policy(policy,typed)
                    self.assertNotIn("nested_profile_sha256",frozen["fixture"])
                    check_fixture_readiness(frozen,typed)
                    check_fixture_readiness(frozen,legacy)
                    packet = reader.call("PUT","/jobs/"+job+"/messages/mine",{"topic":"fixture.notice",
                        "body":{"issue":issue,"reference":"report-one"}})
                    deadline = time.monotonic()+5
                    work = None
                    while time.monotonic() < deadline and not work:
                        work = receiver.call("POST","/claim")
                        if not work:
                            time.sleep(.03)
                    self.assertIsNotNone(work)
                    self.assertEqual(work["id"],"cb-"+digest([subscription,packet["position"]])[:56])
                    receiver.call("PUT","/outcomes/"+work["id"],{"attempt":work["attempt"],"outcome":{
                        "stored":True,"notice":"mine","issue":issue,"reference":"report-one","destination":"fixture-destination"}})
                    broker = FixtureBroker(Client(api.url,token),frozen,binding,root,None,requirements=typed)
                    request = {"id":"notice","operation":"fixture","action":"owner-notice",
                               "arguments":{"kind":kind,"reference":"report-one"}}
                    result = broker.execute("notice",request)
                    self.assertEqual(result,{"fields":{"delivered":True,"notice":"mine"},"receipts":[work["id"]]})
                    # Case/release guards survive the least-privilege path.
                    wrong_case = FixtureBroker(Client(api.url,token),frozen,{**binding,"issue":"neighbor"},root,None,requirements=typed)
                    with self.assertRaises(TimeoutError):
                        wrong_case.execute("notice",request)
                    wrong_target = FixtureBroker(Client(api.url,token),frozen,{**binding,"target":{
                        **binding["target"],"generation":(binding["target"]["generation"] or 0)+1}},root,None,requirements=typed)
                    with self.assertRaisesRegex(ValueError,"different target"):
                        wrong_target.execute("notice",request)
                    legacy_broker = FixtureBroker(Client(api.url,token),frozen,binding,root,None,requirements=legacy)
                    self.assertEqual(legacy_broker.execute("notice",request),result)
                    with self.assertRaises((ValueError,FileNotFoundError)):
                        legacy_broker.execute("other",{**request,"arguments":{"kind":other,"reference":"report-one"}})
                    with self.assertRaises(HTTPError) as denied:
                        reader.call("GET","/jobs/missing-job/messages")
                    self.assertEqual(denied.exception.code,403)

    def test_existing_stage_status_needs_only_status_grant_and_no_start_state(self):
        from scenario_flow import Fixture, fixture_issue
        class Admin:
            def __init__(self,api):
                self.api,self.url = api,api.url
            def call(self,method,path,body=None):
                return self.api(path,(body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with hub(fixture_repository(root/"repo"),root/"core") as api:
                enroll(api.url,root/"keys",json.loads((PROJECT/"flow/patch-maintenance.json").read_text()),admin=Admin(api))
                token = "status-only-owner"
                (root/"owner").write_text(token)
                api("/participants/disposable-callback-owner",{"receiver":"flow","role":"monitor.v1",
                    "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
                owner = Client(api.url,token)
                owner.call("PUT","/jobs/status-fixture",{"receiver":"flow","job_type":"ascin.monitor.v1"})
                api("/grants/only-status",{"recipient":"disposable-callback-owner","job":"status-fixture","tool":"flow.status.v1"})
                api("/grants/only-compact-status",{"recipient":"disposable-callback-owner","job":"status-fixture","tool":"flow.status.compact.v1"})
                selected = owner.call("GET","/hub")
                request = {"batch":"batch-one","issue":"member-one","combined_recipe":{}, "hub":selected["hub"],
                    "target":{key:selected[key] for key in ("generation","release")},"step":"status", "operation":"flow-stage",
                    "arguments":{"stage":"Acceptor","outcome":"passed"}}
                issue = fixture_issue(request)
                configuration = {"core":api.url,"hub":selected["hub"],"credential_file":str(root/"owner"),
                    "fixture_job":"status-fixture","state":str(root/"missing-state"),"nested_flow":str(root/"missing-nested")}
                config = root/"fixture.json"
                config.write_text(json.dumps(configuration))
                policy = {"hub":selected["hub"],"fixture":{"configuration":str(config)}}
                check_fixture_readiness(policy,[{"operation":"fixture","action":"flow-stage","stage":"Acceptor"}])
                receiver = Client(api.url+"/receivers/flow",(root/"keys/flow-receiver").read_text().strip())
                # A previously started fixture is published by its enrolled receiver;
                # this reader still has no start grant or retained local start state.
                api("/invocations/"+issue,{"job":"status-fixture","tool":"flow.start.v1","input":{"request":"Existing fixture"}})
                work = receiver.call("POST","/claim")
                receiver.call("PUT","/outcomes/"+work["id"],{"attempt":work["attempt"],"outcome":{"issue":issue}})
                summary = {"schema":"flow.status.compact.v1","id":issue,"state":"eligible","steps":[{
                    "stage":"Acceptor","receipt":{"report_id":"report-accepted","report":{"outcome":"passed"}}}]}
                receiver.call("PUT","/status/"+issue,{"job":"status-fixture","summary":summary})
                errors = []
                def answer():
                    try:
                        deadline = time.monotonic()+4
                        while time.monotonic() < deadline:
                            work = receiver.call("POST","/claim")
                            if work:
                                receiver.call("PUT","/outcomes/"+work["id"],{"attempt":work["attempt"],
                                    "outcome":{**summary,"observation_revision":digest(summary)}})
                                return
                            time.sleep(.02)
                        raise AssertionError("status receiver did not receive scoped request")
                    except BaseException as error:
                        errors.append(error)
                worker = threading.Thread(target=answer)
                worker.start()
                fixture = Fixture(configuration,request)
                self.assertFalse(hasattr(fixture,"state"))
                self.assertEqual(fixture.stage()[0],{"report":"report-accepted","reached":True})
                worker.join(5)
                self.assertEqual(errors,[])
                with self.assertRaises(HTTPError) as denied:
                    owner.call("PUT","/invocations/unauthorized-start",{"job":"status-fixture","tool":"flow.start.v1","input":{"request":"No start authority"}})
                self.assertEqual(denied.exception.code,403)

    def test_only_matching_declared_paths_trigger_positive_readiness(self):
        policy = {"identities":{"reader":{"routes":[{"method":"GET","path":"/jobs/acceptance/messages",
            "readiness":{"inbox":"acceptance"}}]}}}
        with patch("acceptance_program.Client") as actor:
            check_fixture_readiness(policy,[{"operation":"request","identity":"reader","method":"GET","path":"/hub"}])
            actor.assert_not_called()
        with self.assertRaisesRegex(ValueError,"require enrolled configuration"):
            check_fixture_readiness(policy,[{"operation":"request","identity":"reader","method":"GET","path":"/jobs/acceptance/messages"}])


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
