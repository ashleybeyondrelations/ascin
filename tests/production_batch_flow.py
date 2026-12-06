"""Isolated Flow batch handoff regression. Run with python3 -ISB."""
import copy
import hashlib
import io
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "flow"))
from ascin_flow import Flow, SCRATCH_CLEANUP_ISSUE, digest, encode, open_store
from native_receiver import DisposablePreparation, NativeTargets

ROUTE = json.loads((PROJECT / "flow/native-maintenance.json").read_text())


class IsolatedBatchCore:
    def __init__(self):
        self.batch = None
        self.acceptances = {}
        self.eligible = {}
        self.requests = []
        self.issue_status = []
        self.disposable_report = None

    def call(self, method, path, body=None):
        self.requests.append((method, path))
        if (method, path) == ("PUT", "/production-batch-queue"):
            return copy.deepcopy(self.batch)
        if method == "GET" and path.startswith("/production-eligibility/"):
            return copy.deepcopy(self.issue_status)
        if method == "PUT" and path.startswith("/production-eligibility/"):
            ident = path.rsplit("/", 1)[1]
            self.eligible[ident] = copy.deepcopy(body)
            return body
        if method == "PUT" and path.startswith("/occurrences/"):
            ident = path.rsplit("/", 1)[1]
            if ident in self.acceptances and self.acceptances[ident] != body:
                raise AssertionError("A replay changed acceptance instructions")
            self.acceptances[ident] = copy.deepcopy(body)
            context = body.get("individual_context", json.loads(body["instructions"]))
            if context["stage"] == "Acceptor" and self.disposable_report:
                return copy.deepcopy(self.disposable_report)
            return {"id": ident, "state": "queued"}
        raise AssertionError((method, path))


class TestBatchFlow(unittest.TestCase):
    def test_batch_handoff_replays_exact_legacy_overflow(self):
        from io import BytesIO
        from urllib.error import HTTPError
        from ascin_flow import batch_definitions, digest

        route = ROUTE
        definition = batch_definitions()[2]
        ident = "legacy-batch-occurrence"
        core = IsolatedBatchCore()
        core.batch = {"id":"batch-legacy","stage":"decision",
            "request":{"definition":digest(definition),"revision":6,"workflow_version":3},
            "proof":{},"members":[{"issue":"one","publication_receipt":"publication-one",
                "disposable_acceptance":"acceptance-one"}],
            "decision":{"step":"implementer","occurrence":ident,"prior":{"id":"generation","result":{}},
                "evidence":{"history":"x"*6000}}}
        # Use the legacy request shape and the old exact overflow calculation.
        attempts = []
        original_call = core.call
        def call(method, path, body=None):
            if method == "PUT" and path == "/occurrences/"+ident:
                attempts.append(copy.deepcopy(body))
                if "individual_context" in body:
                    raise HTTPError(path, 409, "Conflict", None,
                        BytesIO(b"occurrence ID already has a different request"))
            return original_call(method, path, body)

        core.call = call
        db = open_store(":memory:")
        try:
            flow = Flow(db, core, core, route, None)
            flow.delivery = core
            flow.advance_production()
            flow.advance_production()
        finally:
            db.close()
        self.assertEqual(attempts[0], attempts[2])
        self.assertEqual(attempts[1], attempts[3])
        control = attempts[0]["individual_context"]
        legacy = attempts[1]
        self.assertEqual(legacy["handoff_overflow"], control)
        self.assertNotIn("individual_context", legacy)
        self.assertEqual(json.loads(legacy["instructions"])["handoff_overflow"], ident)

    def test_batcher_can_place_from_saved_overflow_without_refreshing_the_choice(self):
        from ascin_flow import compact_handoff
        context = {"issue":"case", "stage":"Batcher", "instruction":"Place the accepted change.",
                   "accepted_member":{"evidence":"a"*17000}, "open_batches":[{"batch":"draft", "revision":7}]}
        overflow = compact_handoff(context, [], {}, occurrence="batcher-case")
        self.assertNotIn("open_batches", context)
        self.assertNotIn("accepted_member", context)
        self.assertEqual(context["handoff_overflow"], "batcher-case")
        flow = object.__new__(Flow)
        flow.core = Mock()
        assignment = {"instructions":encode(context), "handoff_overflow":overflow}
        flow.place_member({"id":"case"}, assignment, encode({"batch":"draft", "reason":"Compatible changes"}))
        flow.core.call.assert_called_once_with("PUT", "/batch-placements/case", {"batch":"draft", "expected_revision":7})
        with self.assertRaisesRegex(ValueError, "outside the assignment"):
            flow.place_member({"id":"case"}, assignment, encode({"batch":"another", "reason":"Not offered"}))

    def test_large_handoff_retains_complete_source_for_its_occurrence(self):
        from ascin_flow import compact_handoff
        decision = "café"*6000
        context = {"issue":"case","stage":"Acceptor","instruction":"Inspect accepted evidence.",
                   "history":{},"case_addenda":[{"receipt":"decision","decision":decision}],
                   "installed_verification":{"result":decision},"evidence":[]}
        overflow = compact_handoff(context,[],{},occurrence="occ-acceptance")
        self.assertEqual(overflow["case_addenda"][0]["decision"],decision)
        self.assertEqual(overflow["installed_verification"]["result"],decision)
        self.assertEqual(context["handoff_overflow"],"occ-acceptance")
        self.assertLessEqual(len(encode(context).encode()),16000)

    def test_reexported_supplemental_regression_stays_source_evidence(self):
        from installed_checks import HandoffError

        original = {"invocation":"original","sha256":"a"*64,"size":12}
        supplemental = {"invocation":"supplement","sha256":"b"*64,"size":12}
        previous = {"id":"tester-one","installed_baseline":{"regression":original},
                    "exports":[{"id":"check","tool":"case.check.v1","result":{"regression":supplemental}}]}
        plan = {"mediator":{"report":"mediator-report"},"plan":{"assertions":["installed-behavior"]}}
        history = [previous, {"batch_acceptance":plan}]
        copy = {**supplemental,"invocation":"supplement-copy"}
        program = {"invocation":"installed-program","sha256":"c"*64,"size":12}
        result = {"exports":[{"id":ref["invocation"],"tool":"artifact.put.v1","result":ref}
                             for ref in (copy, program)],
                  "report":{"outcome":"passed","detail":"The existing regression is ready."}}
        Flow.settle_installed_stage("Tester", history, result)
        self.assertNotIn("program", result["installed_tester"]["batch_acceptance"])
        result["report"]["detail"] = json.dumps({"program":copy["invocation"]})
        with self.assertRaisesRegex(HandoffError,"separately from source regressions"):
            Flow.settle_installed_stage("Tester", history, result)
        result["report"]["detail"] = json.dumps({"program":program["invocation"]})
        Flow.settle_installed_stage("Tester", history, result)
        self.assertEqual(result["installed_tester"]["batch_acceptance"]["program"],program)

    def test_handoff_compacts_with_full_report_references_and_preserves_owner_decision(self):
        from ascin_flow import compact_handoff, encode
        earlier = {"stage":"Reviewer","report_id":"review-report"}
        later = {"stage":"Mediator","report_id":"later-report"}
        context = {
            "instruction":"Read the complete blocking finding.", "evidence":[],
            "history":{
                "Reviewer":{"receipt":"review-report","outcome":"failed","detail":"é"*8000},
                "Mediator":{"receipt":"later-report","outcome":"passed","detail":"Continue with the reviewed recipe."},
            },
            "case_owner_decisions":[{"parent":"old","decision":"å"*4000},
                                    {"parent":"recent","decision":"Keep live verification at acceptance."}],
            "case_addenda":[{"receipt":"early-mediator-report","decision":"ä"*5000},
                            {"receipt":"later-report","decision":"Preserve this finding."}],
        }
        evidence = {}
        compact_handoff(context,[earlier,later],evidence)
        self.assertLessEqual(len(encode(context).encode()),16000)
        self.assertEqual(context["history"]["Reviewer"]["receipt"], "review-report")
        self.assertNotIn("detail", context["history"]["Reviewer"])
        self.assertIn("review-report", evidence)
        self.assertIn("early-mediator-report", evidence)
        self.assertIn("old", evidence)
        self.assertIn("recent", evidence)
        self.assertEqual(context["owner_decision"],"Keep live verification at acceptance.")
        self.assertEqual(context["case_addenda"][1]["decision"],"Preserve this finding.")

    def test_approval_by_job_binds_members_and_confirmed_production_release(self):
        from batch_approval import approve
        from ascin_flow import batch_definitions, digest
        from unittest.mock import Mock
        core = Mock()
        canonical = Mock()
        canonical.head.return_value = "a"*40
        draft = {"job":"batch-1","attempt":None,"revision":5,"issues":["first","second"]}
        serving = {"hub":"configured-production","release":"production-release","generation":9,"draining":False}
        def request(method, path, body=None):
            if path == "/batch-jobs/batch-1":
                return draft
            if path == "/hub":
                return serving
            if method == "PUT":
                return {"id":path.split("/")[-1],"request":body}
            return {"id":path.split("/")[-1]}
        core.call.side_effect = request
        batch = approve(core,canonical,"batch-1","configured-production")
        self.assertEqual(batch["request"], {"batch_job":"batch-1","revision":5,"issues":["first","second"],
            "expected_main":"a"*40,"expected_generation":9,"expected_release":"production-release",
            "definition":digest(batch_definitions()[0])})
        draft["attempt"] = batch["id"]
        self.assertEqual(approve(core,canonical,"batch-1","configured-production")["id"], batch["id"])
        canonical.head.assert_called_once()
        with self.assertRaisesRegex(ValueError,"different production hub"):
            approve(core,canonical,"batch-1","other-production")

    def test_automatic_package_signs_the_exact_disposable_artifact(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            host, production, staging = (root/name for name in ("test", "production", "stage"))
            host.mkdir()
            production.mkdir()
            private = root/"test-key.pem"
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", private], check=True)
            public = subprocess.check_output(["openssl", "pkey", "-in", private, "-pubout"])
            (host/"approval.pub").write_bytes(public)
            (host/"host.json").write_text(encode({"host_id":"test-host", "hub_id":"test-hub"}))
            (host/"journal.json").write_text(encode({"hub_id":"test-hub", "pending":None, "selected":{
                "host_id":"test-host", "release_id":"before", "generation":1, "schema_version":33,
                "dataset_id":"current"}}))
            policy = {"host_id":"test-host", "hub_id":"test-hub", "staging_root":str(staging),
                      "approval_key":str(private), "cases":{"case":{"schema_version":33, "requests":[
                          {"method":"GET", "path":"/hub", "field":["release"], "equals":"{release}"}]}}}
            (production/"approval.pub").write_bytes(public)
            with self.assertRaisesRegex(ValueError, "disposable-only"):
                DisposablePreparation(policy, host, production, [])
            (production/"approval.pub").unlink()
            authorizer = DisposablePreparation(policy, host, production, [])
            files = {"artifacts":b"exact preflight binary", "releases":b"release evidence"}
            digests = {folder:hashlib.sha256(value).hexdigest() for folder, value in files.items()}
            for folder, value in files.items():
                (staging/folder).mkdir(parents=True)
                suffix = ".json" if folder == "releases" else ""
                path = staging/folder/(digests[folder]+suffix)
                path.write_bytes(value)
                if folder == "artifacts":
                    path.chmod(0o700)
            artifact = digests["artifacts"]
            receipt = {"build":"preflight", "artifact_sha256":artifact, "commit":"a"*40}
            stage = {"publication":"after", "commit":receipt["commit"], "artifact_sha256":artifact,
                     "manifest_sha256":"a"*64, "release_evidence_sha256":digests["releases"]}
            output = root/"approvals"/"pub"
            with patch("native_receiver.prepare", return_value={**stage, "artifact_sha256":"b"*64}):
                with self.assertRaisesRegex(ValueError, "independent review and build"):
                    authorizer.package(output, "pub", receipt, "case")
                self.assertFalse(output.exists())
            with patch("native_receiver.prepare", return_value=stage) as prepare:
                authorizer.package(output, "pub", receipt, "case")
                prepare.assert_called_once_with("pub",33,{"release":"before", "schema_version":33})
            self.assertEqual((host/"artifacts"/artifact).read_bytes(), files["artifacts"])
            (host/"artifacts"/artifact).unlink()
            authorizer.transfer_staged(stage)
            self.assertEqual((host/"artifacts"/artifact).read_bytes(),files["artifacts"])
            (host/"artifacts"/artifact).write_bytes(b"different bytes")
            with self.assertRaisesRegex(ValueError,"staged artifacts/"):
                authorizer.transfer_staged(stage)
            (host/"artifacts"/artifact).unlink()
            authorizer.transfer_staged(stage)
            request = output/"disposable.json"
            document = json.loads(request.read_text())
            self.assertEqual((document["host_id"], document["release_id"], document["expected_generation"]),
                             ("test-host", "after", 1))
            subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", host/"approval.pub",
                            "-rawin", "-in", request, "-sigfile", output/"disposable.sig"],
                           check=True, capture_output=True)
            self.assertFalse((output/"production.json").exists())
            self.assertEqual(json.loads((output/"probe.json").read_text())["artifact_sha256"], artifact)
            recipe=policy["cases"]["case"]
            recipe["schema_version"]=35
            changed=root/"approvals"/"schema-change"
            with self.assertRaisesRegex(ValueError,"exact disposable release"):
                authorizer.package(changed,"schema-pub",receipt,"case")
            recipe["migration_paths"]={"before":["originating-thread.v34","batch-jobs.v35"]}
            with (patch("native_receiver.snapshot_input",return_value="isolated-snapshot") as snapshot,
                  patch("native_receiver.prepare",return_value=stage) as prepare):
                authorizer.package(changed,"schema-pub",receipt,"case")
                self.assertEqual(snapshot.call_args.args[:2],(production,host))
                prepare.assert_called_once_with("schema-pub",35,{"release":"before","schema_version":33},
                    migrations=recipe["migration_paths"]["before"],snapshot="isolated-snapshot")
            managed=json.loads((changed/"disposable.json").read_text())
            self.assertNotEqual(managed["dataset_id"],"current")
            self.assertEqual(managed["drain_seconds"],30)
            # The reviewed-build path predicts its target from the actual executable,
            # before issuing any release publication or launcher trial.
            modern = root/"approvals"/"reviewed-schema-change"
            schema = {"schema_version":35, "receipt":"schema-smoke", "migration_catalog":[
                *(f"prior-{index}" for index in range(33)),"originating-thread.v34","batch-jobs.v35"]}
            policy["allowed_migrations"] = ["originating-thread.v34","batch-jobs.v35"]
            authorizer.clients = [object()]
            with (patch("native_receiver.reviewed_schema",return_value=schema),
                  patch("native_receiver.snapshot_input",return_value="isolated-snapshot"),
                  patch("native_receiver.prepare",return_value={**stage,"schema_version":35}) as prepared,
                  patch("native_receiver.prepare_disposable_launcher",
                        return_value={"launcher_sha256":"d"*64,"trial":"launcher-trial"}) as launcher):
                authorizer.package(modern,"reviewed-pub",receipt,"case",checks={"fixture":True},raw_recipe=b"{}")
                self.assertEqual(prepared.call_args.args[-2],35)
                self.assertEqual(prepared.call_args.kwargs["migrations"],policy["allowed_migrations"])
                launcher.assert_called_once()
            self.assertEqual(json.loads((modern/"stage.json").read_text())["schema_observation"],schema)
            signed = json.loads((modern/"disposable.json").read_text())
            self.assertEqual(signed["required_launcher_sha256"],"d"*64)
            self.assertNotEqual(signed["dataset_id"],"current")

            self.assertEqual(managed["expected_generation"],1)

    def test_describe_adds_waiting_details_to_the_eligible_status(self):
        with tempfile.TemporaryDirectory() as root:
            db = open_store(Path(root) / "flow.sqlite")
            try:
                receiver = IsolatedBatchCore()
                flow = Flow(db, receiver, None, ROUTE, receiver)
                issue = {"id":"alpha", "digest":digest(ROUTE), "stage":"Acceptor",
                         "state":"running", "detail":"", "position":4,
                         "definition":json.dumps(ROUTE)}
                self.assertNotIn("production_waiting", flow.describe(issue))
                self.assertEqual(receiver.requests, [])

                db.execute("INSERT INTO published_eligibility VALUES (?)", ("alpha",))
                issue["state"] = "eligible"
                self.assertEqual(flow.describe(issue)["production_batches"], [])
                waiting = {"message":"Waiting for an explicit production batch",
                           "disposable_acceptance":"alpha-disposable"}
                receiver.issue_status = {"batches":[], "waiting":waiting}
                status = flow.describe(issue)
                self.assertEqual(status["state"], "eligible")
                self.assertEqual(status["production_batches"], [])
                self.assertEqual(status["production_waiting"], waiting)

                receiver.issue_status = [{"id":"first", "stage":"accepted"}]
                status = flow.describe(issue)
                self.assertEqual(status["state"], "accepted")
                self.assertEqual(status["production_batches"], receiver.issue_status)
                self.assertNotIn("production_waiting", status)
            finally:
                db.close()

    def test_individual_schema_change_requires_a_managed_migration_receipt(self):
        route = json.loads((PROJECT / "flow/patch-maintenance.json").read_text())
        commit = "a"*40
        artifact = "b"*64
        definition = digest(route)
        candidate = {"commit":commit,"check":"review","build":"build","artifact_sha256":artifact}
        for changed in (False, True):
            with self.subTest(changed=changed), tempfile.TemporaryDirectory() as root:
                db = open_store(Path(root)/"flow.sqlite")
                self.addCleanup(db.close)
                inspection = {"issue":"case","definition":definition,"build":"build",
                              "baseline":{"release":"schema-41","schema_version":41},
                              "candidate":{"commit":commit},"changes_schema":changed}
                if changed:
                    inspection["package"] = {"schema_version":42,
                        "starts":[{"release":"schema-41","scripts":[{"id":"custody.v42"}]}]}
                checks = {"issue":"case","build":"build","definition":definition}
                compile_step = {"stage":"Compile","id":"build","exports":[],
                    "observed":{"preparation":{"candidate":candidate,"checks":checks},"artifact_sha256":artifact},
                    "report":{"outcome":"passed","detail":"Reviewed build."}}
                with db:
                    db.execute("""INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail)
                        VALUES('case','job','Update the data model.',?,?,'InspectMigration',1,'running','')""",
                        (encode(route),definition))
                    db.execute("INSERT INTO steps VALUES ('case',0,'Compile','{}',?)",(encode(compile_step),))
                recorded = {}
                def call(method,path,body=None):
                    ident = path.rsplit("/",1)[1]
                    if path.startswith("/occurrences/"):
                        if method == "GET":
                            return {"awaiting_owner":False,"continuation":None}
                        recorded["migrator"] = body
                        return {"id":ident,"state":"succeeded","report_id":"migrator-report",
                                "report":{"outcome":"passed","detail":"{}"},
                                "exports":[{"id":"inspection-read","tool":"receipt.inspect.v1"}]}
                    tool = body["tool"]
                    recorded[tool] = (ident,body)
                    if tool == "maintenance.inspect-migration.v1":
                        return {"state":"succeeded","result":inspection}
                    if tool == "maintenance.rehearse-migration.v1":
                        return {"state":"succeeded","result":{"build":"build","migrator_report":"migrator-report",
                                            "inspection":recorded["maintenance.inspect-migration.v1"][0]}}
                    if tool == "maintenance.deploy.v1":
                        return {"state":"remote-queued"}
                    raise AssertionError(tool)
                core = Mock()
                core.call.side_effect = call
                flow = Flow(db,core,None,route,core)
                def current():
                    return db.execute("SELECT * FROM issues WHERE id='case'").fetchone()
                flow.advance(current())
                inspected = recorded["maintenance.inspect-migration.v1"][0]
                if changed:
                    self.assertEqual(current()["stage"],"Migrator")
                    flow.advance(current())
                    self.assertEqual(recorded["migrator"]["evidence"], [inspected])
                    self.assertEqual(current()["stage"],"RehearseMigration")
                    flow.advance(current())
                    rehearse, request = recorded["maintenance.rehearse-migration.v1"]
                    self.assertEqual(request["input"], {"publication_receipt":"build","inspection":inspected,
                                                       "migrator_report":"migrator-report"})
                else:
                    self.assertNotIn("migrator", recorded)
                self.assertEqual(current()["stage"],"Deploy")
                flow.advance(current())
                deploy = core.call.call_args.args[2]["input"]["publication"]
                self.assertEqual(deploy["migration"], {"inspection":inspected,
                    **({"rehearsal":rehearse} if changed else {})})

    def test_rehearsal_cannot_be_reused_for_a_different_disposable_start(self):
        native = object.__new__(NativeTargets)
        native.disposable = Mock()
        candidate = {"commit":"a"*40}
        inspected = {"build":"build","changes_schema":True,"baseline":{"release":"before","generation":5},
                     "package":{"commit":candidate["commit"],"starts":[{"release":"before"}]}}
        rehearsal = {"inspection":"inspect","build":"build","package":inspected["package"],
                     "rehearsal":"copied-migration"}
        native.disposable.migration_inspection.return_value = inspected
        native.receipt = Mock(side_effect=lambda ident, _: {"inspect":inspected,"rehearsed":rehearsal}[ident])
        binding = {"inspection":"inspect","rehearsal":"rehearsed"}
        self.assertEqual(native.deployment_migration(binding,True,{},candidate,"build"),rehearsal)
        native.disposable.migration_inspection.return_value = {
            **inspected,"baseline":{**inspected["baseline"],"generation":6}}
        with self.assertRaisesRegex(ValueError,"baseline changed"):
            native.deployment_migration(binding,True,{},candidate,"build")
        with self.assertRaisesRegex(ValueError,"package is missing"):
            native.deployment_migration(None,True,{},candidate,"build")

    def test_coder_without_a_failure_route_sends_fixture_evidence_to_mediator(self):
        route = json.loads((PROJECT / "flow/patch-maintenance.json").read_text())
        del route["installed_checks"]
        retained = {"id":"saved-patch","tool":"artifact.put.v1"}
        diagnostic = {"id":"fixture-error","tool":"case.check.v1"}
        report = {"id":"coder-occurrence","state":"succeeded","report_id":"coder-report",
                  "exports":[retained, diagnostic],
                  "report":{"outcome":"failed","detail":"The fixture never created the assignment row."}}
        plan = {"next_stage":"Tester","return_stage":None,"reason":"Fixture initialization failed.",
                "work":"Correct the missing assignment row and carry forward the existing patch.",
                "evidence":[retained["id"], diagnostic["id"]]}
        mediator = {"id":"mediator-occurrence","state":"succeeded","report_id":"mediator-report",
                    "exports":[],"report":{"outcome":"passed","detail":encode(plan)}}
        with tempfile.TemporaryDirectory() as root:
            db = open_store(Path(root) / "flow.sqlite")
            self.addCleanup(db.close)
            core = Mock()
            core.call.side_effect = [report, {"awaiting_owner":False,"continuation":None}, mediator]
            flow = Flow(db, core, None, route, core)
            with db:
                db.execute("""INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail)
                    VALUES('case','job','request',?,?,'Coder',0,'running','')""", (encode(route), digest(route)))
            def current():
                return db.execute("SELECT * FROM issues WHERE id='case'").fetchone()
            flow.advance(current())
            self.assertEqual(current()["stage"],"Mediator")
            self.assertEqual(flow.describe(current())["last_halt"]["receipt"],"coder-report")
            flow.advance(current())
            body = core.call.call_args.args[2]
            self.assertNotIn("halted_occurrence", body)
            self.assertEqual(set(body["evidence"]), {"saved-patch","fixture-error","coder-report"})
            self.assertEqual(current()["stage"],"Tester")
            self.assertEqual(current()["state"],"running")
            self.assertEqual(flow.describe(current())["case_sources"]["owner_decisions"], [])

    def test_scratch_acceptor_must_read_the_installed_probe_receipt(self):
        reference = {"invocation":"probe-proof", "sha256":"a"*64, "size":100}
        for reads_proof in (False, True):
            with self.subTest(reads_proof=reads_proof), tempfile.TemporaryDirectory() as root:
                db = open_store(Path(root) / "flow.sqlite")
                try:
                    receiver = IsolatedBatchCore()
                    flow = Flow(db, receiver, None, ROUTE, receiver)
                    with db:
                        db.execute("""INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail)
                            VALUES(?,'job','request',?,?,'Acceptor',3,'running','')""",
                            (SCRATCH_CLEANUP_ISSUE, encode(ROUTE), digest(ROUTE)))
                        for pos, (stage, ident, exports, observed) in enumerate((
                            ("Implementer", "implement", [{"tool":"case.publish.v1","id":"publication"}], {}),
                            ("Deploy", "deployment", [], {}),
                            ("Verify", "verification", [], {"artifact_sha256":"b"*64, "scratch_probe":reference}),
                        )):
                            result = {"stage":stage, "id":ident, "exports":exports, "observed":observed,
                                      "report":{"outcome":"passed","detail":""}}
                            db.execute("INSERT INTO steps VALUES (?,?,?,'{}',?)",
                                       (SCRATCH_CLEANUP_ISSUE, pos, stage, encode(result)))

                    issue = db.execute("SELECT * FROM issues WHERE id=?", (SCRATCH_CLEANUP_ISSUE,)).fetchone()
                    flow.advance(issue)
                    occurrence, body = next(iter(receiver.acceptances.items()))
                    handoff = body.get("individual_context", json.loads(body["instructions"]))
                    self.assertEqual(handoff["scratch_probe"], reference)
                    self.assertEqual(handoff["scratch_verification"], "verification")
                    self.assertEqual(flow.describe(issue)["scratch_probe"], reference)
                    self.assertEqual(receiver.requests, [("PUT", "/occurrences/" + occurrence)])
                    self.assertEqual(receiver.eligible, {})

                    read_reference = reference if reads_proof else {**reference, "invocation":"unrelated"}
                    receiver.disposable_report = {"id":occurrence, "state":"succeeded",
                        "report_id":"acceptance", "report":{"outcome":"passed","detail":""},
                        "exports":[{"id":"read-proof", "tool":"artifact.read.v1",
                                    "result":{"reference":read_reference}}]}
                    flow.advance(issue)
                    issue = db.execute("SELECT * FROM issues WHERE id=?", (SCRATCH_CLEANUP_ISSUE,)).fetchone()
                    self.assertEqual(issue["state"], "eligible" if reads_proof else "blocked")
                    if reads_proof:
                        flow.publish_eligibility(issue)
                        self.assertEqual(receiver.eligible[SCRATCH_CLEANUP_ISSUE]["acceptance"], "acceptance")
                    else:
                        self.assertEqual(receiver.eligible, {})
                finally:
                    db.close()

    def test_native_probe_requires_real_cleanup_before_exporting_proof(self):
        binary = b"installed executable"
        artifact = hashlib.sha256(binary).hexdigest()
        run = "scratch-" + digest([SCRATCH_CLEANUP_ISSUE, "publication"])[:32]

        def reference(ident, content):
            return {"invocation":ident, "sha256":hashlib.sha256(content.encode()).hexdigest(),
                    "size":len(content.encode())}

        for outcome in ("removed", "absent", "digest-mismatch", "negative-accepted", "wrong-host", "production"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as root:
                core, api = Mock(), Mock(url="http://127.0.0.1:9111", token="disposable")
                disposable = Path(root)
                production = disposable / "production"
                targets = NativeTargets(core, {"disposable":disposable, "production":production}, disposable)
                deploy = {"release":"release", "artifact_sha256":artifact, "commit":"commit",
                          "publication_receipt":"publication", "generation":3}
                publication = {**deploy, "base":"base", "tree":"tree", "build":"preflight", "check":"review"}
                case = {"issue":SCRATCH_CLEANUP_ISSUE, "worker":"flow-implementer", "report":{"outcome":"passed"}}
                review = {"base":"base", "commit":"commit", "tree":"tree", "passed":True,
                          "patch":reference("patch", "patch"), "regression":reference("regression", "regression")}
                targets.receipt = Mock(return_value={"release_id":"release",
                    "manifest":{"build":"preflight", "check":"check", "artifact_sha256":artifact,
                                "source":{"commit":"commit"}}})
                build_job = {"source_commits":{"coordination-source":"commit"}, "candidate":"review"}
                records = {"preflight":{"id":"preflight", "job":build_job, "artifact_sha256":artifact,
                                        "result":{"passed":True}},
                           "check":{"id":"check", "job":build_job},
                           "review":{"id":"review", "result":review},
                           "regression":{"id":"regression"}, "baseline":{"id":"baseline"}}
                targets.record = Mock(side_effect=lambda ident, _: records[ident])
                targets.occurrence = Mock(return_value={**case, "worker":"flow-tester", "exports":[
                    {"id":"baseline", "tool":"case.check.v1",
                     "result":{"passed":False, "patch":None, "regression":review["regression"], "base":"base"}}]})
                targets.inspect = Mock(return_value=(api, {"generation":3}))
                events, retained = [], {}

                def handoff(method, path, body):
                    if path.startswith("/handoffs/"):
                        events.append(("handoff", path.split("/")[2]))

                def installed(method, path, body=None):
                    if method == "GET":
                        self.assertEqual(path, "/disposable-scratch/" + SCRATCH_CLEANUP_ISSUE)
                        return {"host":str(production if outcome == "wrong-host" else disposable)}
                    if path.startswith("/jobs/"):
                        return build_job
                    self.assertEqual((method, path), ("PUT", "/disposable-scratch/" + SCRATCH_CLEANUP_ISSUE))
                    self.assertEqual(body["host"], str(disposable))
                    self.assertEqual(body["verification"], run)
                    self.assertEqual(body["patch"], reference(run+"-patch", "patch"))
                    events.append(("cleanup", None))
                    return {"state":"absent" if outcome == "absent" else "removed",
                            "build":run+"-owned", "other_build":run+"-neighbor", "artifact_sha256":artifact,
                            "owned_scratch_before":True, "owned_scratch_after":False,
                            "other_scratch_preserved":True}

                def tool(client, ident, job, tool, inputs):
                    if tool == "artifact.put.v1":
                        retained[ident] = inputs["content"]
                        events.append(("retain", ident))
                        return {"result":reference(ident, inputs["content"])}
                    if tool == "artifact.read.v1":
                        ref = inputs["invocation"]
                        events.append(("read", ident))
                        return {"id":ident, "result":{"reference":inputs, "content":retained.get(ref, ref)}}
                    self.assertIs(client, api)
                    self.assertEqual(tool, "coordination.build.v1")
                    self.assertEqual(ident, job)
                    events.append(("build", ident))
                    return {"id":ident, "job":{"id":job}, "artifact_sha256":artifact,
                            "result":{"scratch_owned":True, "commit":"commit"}}

                def download(request, timeout):
                    self.assertTrue(request.full_url.endswith("/" + run + "-owned"))
                    self.assertEqual(request.get_header("Authorization"), "Bearer disposable")
                    events.append(("download", None))
                    return io.BytesIO(b"corrupt" if outcome == "digest-mismatch" else binary)

                core.call.side_effect = handoff
                api.call.side_effect = installed
                api.http.open.side_effect = download
                negative = {"missing_evidence_refused":True, "missing_evidence_scratch_preserved":True,
                            "refusal":"retained build artifact unavailable: missing"}
                work = {"id":"observation", "input":{"deployment_receipt":"deploy"}}
                if outcome == "negative-accepted":
                    negative["missing_evidence_refused"] = False
                with patch("native_receiver.invoke", side_effect=tool), patch("native_receiver.subprocess.run") as cmd:
                    cmd.return_value.stdout = encode(negative)
                    if outcome == "removed":
                        proof = targets.scratch_cleanup_probe(api, disposable, work, deploy, publication, case)
                        evidence = json.loads(retained[proof["invocation"]])
                        self.assertEqual(evidence["deployment"], "deploy")
                        self.assertNotIn(("handoff", "deploy"), events)
                        self.assertEqual(evidence["proof"]["build_download_after_cleanup"]["sha256"], artifact)
                        cleanup_at = events.index(("cleanup", None))
                        self.assertLess(events.index(("build", run+"-owned")), cleanup_at)
                        self.assertLess(events.index(("build", run+"-neighbor")), cleanup_at)
                        self.assertLess(events.index(("handoff", run+"-"+digest("observation")[:8]+"-retained")), cleanup_at)
                        self.assertGreater(events.index(("download", None)), cleanup_at)
                        self.assertGreater(events.index(("read", run+"-after-patch")), cleanup_at)
                        self.assertEqual(events[-1], ("handoff", proof["invocation"]))
                    else:
                        target = production if outcome == "production" else disposable
                        with self.assertRaises(ValueError):
                            targets.scratch_cleanup_probe(api, target, work, deploy, publication, case)
                        self.assertNotIn(run+"-"+digest("observation")[:8]+"-proof", retained)
                        if outcome in ("production", "wrong-host"):
                            self.assertEqual(events, [])
                            core.call.assert_not_called()
                        if outcome == "negative-accepted":
                            self.assertNotIn(("cleanup", None), events)
                        if outcome == "absent":
                            self.assertNotIn(("download", None), events)

    def test_late_job_and_restart_preserve_per_issue_batch_handoff(self):
        network_attempts = []
        original = socket.socket.connect, socket.create_connection, socket.socket.connect_ex

        def forbidden(*args, **kwargs):
            network_attempts.append(args)
            raise AssertionError("Production/network was contacted")

        socket.socket.connect = socket.create_connection = socket.socket.connect_ex = forbidden
        try:
            with tempfile.TemporaryDirectory() as root:
                db_path = Path(root) / "flow.sqlite"
                receiver = IsolatedBatchCore()
                db = open_store(db_path)
                try:
                    flow = Flow(db, receiver, None, ROUTE, receiver)

                    def fixture(issue):
                        with db:
                            db.execute("""INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail)
                                VALUES(?,?,?,?,?,'Acceptor',4,'eligible','')""",
                                (issue, issue, issue, encode(ROUTE), digest(ROUTE)))
                            evidence = [
                                {"stage":"Implementer","exports":[{"tool":"case.publish.v1","id":issue+"-review"}]},
                                {"stage":"Deploy","id":issue+"-deploy"},
                                {"stage":"Verify","id":issue+"-verify"},
                                {"stage":"Acceptor","id":issue+"-acceptor","report_id":issue+"-disposable"},
                            ]
                            for position, receipt in enumerate(evidence):
                                db.execute("INSERT INTO steps VALUES (?,?,?,'{}',?)",
                                    (issue, position, receipt["stage"], encode(receipt)))

                    fixture("alpha")
                    fixture("beta")
                    flow.tick()
                    flow.tick()
                    self.assertEqual(set(receiver.eligible), {"alpha", "beta"})
                    self.assertEqual(receiver.acceptances, {})
                    self.assertEqual(receiver.eligible["alpha"]["acceptance"], "alpha-disposable")
                    production = {"batch":"first","generation":8,"artifact_sha256":"a"*64,
                                  "commit":"a"*40,"observation":"batch-observation"}
                    receiver.batch = {
                        "id":"first", "stage":"accepting", "proof":{"production":production},
                        "members":[{"issue":issue, "definition":digest(ROUTE),
                            "production_occurrence":issue+"-production", "production_parent":issue+"-acceptor",
                            "disposable_acceptance":issue+"-disposable"} for issue in ("alpha", "beta")],
                    }
                    fixture("late")
                    flow.tick()
                    self.assertEqual(receiver.eligible["late"]["publication"], "late-review")
                    self.assertEqual(set(receiver.acceptances), {"alpha-production", "beta-production"})
                    original_handoff = copy.deepcopy(receiver.acceptances)
                    db.close()
                    db = open_store(db_path)
                    flow = Flow(db, receiver, None, ROUTE, receiver)
                    flow.tick()
                    self.assertEqual(receiver.acceptances, original_handoff)
                    for issue in ("alpha", "beta"):
                        body = receiver.acceptances[issue+"-production"]
                        instructions = json.loads(body["instructions"])
                        self.assertEqual(body["parent"], issue+"-acceptor")
                        self.assertEqual(instructions["production"], production)
                        self.assertEqual(instructions["disposable_acceptance"], issue+"-disposable")
                    self.assertEqual(db.execute("SELECT count(*) FROM published_eligibility").fetchone()[0], 3)
                finally:
                    db.close()
        finally:
            socket.socket.connect, socket.create_connection, socket.socket.connect_ex = original
        self.assertFalse(network_attempts)


if __name__ == "__main__":
    unittest.main(verbosity=2)
