"""Exercise the installed-check route with real Flow and receiver logic and local I/O doubles."""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
import shutil
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "flow"))
from ascin_flow import Flow, encode, open_store
import handoff_rehearsal as rehearsal
import installed_checks as installed
import native_receiver as native


BASE = "a" * 40
COMMIT = "b" * 40
TREE = "c" * 40
BINARY = b"disposable candidate"
ARTIFACT = hashlib.sha256(BINARY).hexdigest()
STEPS = [
    {"id": "marker", "operation": "fixture.marker.v1", "field": "value", "equals": "candidate-marker"},
    {"id": "fixture", "operation": "fixture.job-open.v1", "field": "commit",
     "equals": {"bound": "commit"}},
]


def retained_context(body):
    """Inspect machine control data in this dispatch double, not the provider prompt."""
    inline = json.loads(body["instructions"])
    if "individual_context" in body:
        assert set(inline) == {"job","task","context"} and len(body["instructions"].encode()) <= 1024
        return body["individual_context"]
    if inline.get("handoff_overflow"):
        context = body["handoff_overflow"]
        assert context["stage"] == inline["stage"]
        assert context["issue"] == inline["issue"]
        return context
    return inline


def mock_stage(body, stage):
    context = {**retained_context(body), "stage":stage}
    if "individual_context" in body:
        return {**body, "individual_context":context}
    # Only the local controller double is rewritten; the real body remains pinned.
    return {**body, "instructions":encode(context)}


def ref(ident, content):
    data = content.encode()
    return {"invocation": ident, "sha256": hashlib.sha256(data).hexdigest(), "size": len(data)}


def entry(ident, tool, data):
    return {"id": ident, "tool": tool, "result": data}


def missing(path):
    return HTTPError(path, 404, "missing", {}, None)


class InstalledChecks(unittest.TestCase):
    def test_heartbeat_continues_during_a_long_delivery(self):
        from native_receiver import receiver_heartbeat

        successive_updates = threading.Event()
        renewals = []

        def call(method, path, body=None):
            if method == "GET":
                return [{"revoked": False, "revision": 2, "spec": {"expected_site": "disposable"}},
                        {"revoked": True, "revision": 1, "spec": {"expected_site": "disposable"}}]
            renewals.append((path, body))
            if len(renewals) >= 2:
                successive_updates.set()

        with receiver_heartbeat(SimpleNamespace(call=call), "disposable", interval=.02) as ready:
            self.assertTrue(ready.wait(2))
            self.assertTrue(successive_updates.wait(2))
        self.assertTrue(all(update == ("/connectors/2/health",
                                       {"connected": True, "reported_site": "disposable"})
                            for update in renewals))

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.host = self.root / "disposable"
        self.host.mkdir()
        self.local = self.root / "prepared"
        self.db = open_store(self.root / "flow.sqlite")
        self.addCleanup(self.db.close)
        self.occurrences, self.receipts, self.assignments = {}, {}, {}
        self.contents, self.jobs, self.fixture_jobs = {}, {}, {}
        self.manifest_jobs = {}
        self.manifest_operations = {}
        self.manifest_rows = None
        self.lose_manifest_reply = False
        self.handoffs, self.work = [], {}
        self.installs = self.opens = self.inspections = self.marker_reads = 0
        self.marker = "candidate-marker"
        self.lose_install = self.lose_fixture = self.omit_required_check = False
        self.recipe_steps = deepcopy(STEPS)

        definition_path = Path(__file__).resolve().parents[1] / "flow/patch-maintenance.json"
        definition = json.loads(definition_path.read_text())
        for node in definition["steps"].values():
            node.pop("brief_revision", None)
        self.flow = Flow(self.db, self, None, definition, self, self)
        reads = {"fixture.marker.v1": {"path": "/fixture-marker", "fields": ["value"]}}
        policy = SimpleNamespace(host=self.host, pool=None, policy={"hub_id": "launcher-fixture"}, installed_reads=reads,
                                 package=self.package, transfer_staged=lambda *_: None,
                                 migration_inspection=self.migration_inspection)
        hosts = {"disposable": self.host, "production": self.root / "production"}
        self.targets = native.NativeTargets(self, hosts, self.local, policy, receiver="native-disposable")
        self.targets.inspect = self.inspect
        prior = {"schema_version": 37, "generation": 8, "release_id": "release-old"}
        self.journal(prior, {})
        self.issue = "case-fresh"
        self.flow.start_issue({"id": self.issue, "job": "intake",
                               "input": {"request": "Prove the installed build opens a job on its own source pin."}})
        self.save("intake", self.issue, "flow.start.v1", {"issue":self.issue})
        replace = patch("native_receiver.subprocess.run", side_effect=self.activate)
        replace.start()
        self.addCleanup(replace.stop)
        runner = patch("native_receiver.invoke", side_effect=self.invoke)
        runner.start()
        self.addCleanup(runner.stop)

    def journal(self, selected, transactions):
        (self.host / "journal.json").write_text(encode({"pending": None, "selected": selected,
                                                       "transactions": transactions}))

    def migration_inspection(self, publication, candidate, case):
        selected = json.loads((self.host / "journal.json").read_text())["selected"]
        baseline = {key: selected[key] for key in ("schema_version", "generation")}
        baseline.update(release=selected["release_id"], commit=BASE,
                        artifact_sha256="a" * 64, dataset_id="fixture")
        return {"issue": case["issue"], "definition": case["definition"], "build": publication,
                "candidate": {**candidate, "schema_version": 37, "migration_catalog": []},
                "baseline": baseline, "changes_schema": False}

    def package(self, directory, publication, candidate, issue, *, attempt, checks, raw_recipe,
                migration, migration_link):
        self.assertIsNone(migration)
        if migration_link:
            self.assertEqual(set(migration_link), {"inspection"})
            inspection = self.receipts[migration_link["inspection"]]
            self.assertEqual(inspection["tool"], "maintenance.inspect-migration.v1")
            self.assertEqual(inspection["result"]["build"], publication)
        self.assertEqual(issue, self.issue)
        self.assertEqual(candidate["artifact_sha256"], ARTIFACT)
        directory.mkdir(parents=True)
        stage = {"commit": COMMIT, "artifact_sha256": ARTIFACT, "schema_version": 37,
                 "publication": "release-new", "manifest_sha256": "manifest",
                 "release_evidence_sha256": "release-evidence"}
        signed = {"transaction_id": "install-once", "release_id": "release-new", "expected_generation": 8,
                  "manifest_sha256": "manifest", "release_evidence_sha256": "release-evidence",
                  "hub_id": "launcher-fixture"}
        for name, value in (("stage", stage), ("disposable", signed), ("installed-checks", checks)):
            (directory / (name + ".json")).write_text(encode(value))
        if raw_recipe is not None:
            (directory / "recipe.json").write_bytes(raw_recipe)

    def activate(self, command, **_):
        self.installs += 1
        request = command[-2].read_bytes()
        selected = {"schema_version": 37, "generation": 9, "release_id": "release-new"}
        self.journal(selected, {"install-once": {"phase": "confirmed", "target": selected,
                       "approval_sha256": hashlib.sha256(request).hexdigest()}})
        if self.lose_install:
            self.lose_install = False
            raise TimeoutError("lost install reply before delivery was recorded")

    def inspect(self, host, expected):
        self.assertEqual(host, self.host)
        self.assertEqual(expected["artifact_sha256"], ARTIFACT)
        self.inspections += 1
        state = {"generation": 9, "release": "release-new", "hub": "hub-fixture", "fixture_marker": self.marker,
                 "schema_version": 37}
        return SimpleNamespace(call=self.fixture_call), state

    def fixture_call(self, method, path, inputs=None):
        if path.startswith("/jobs/installed-manifests-"):
            job = path.split("/")[2]
            if method == "PUT":
                expected = {"receiver": "ascin.coordination", "job_type": "ascin.build-release.v1"}
                self.assertEqual(inputs, expected)
                return deepcopy(self.manifest_jobs.setdefault(job, {
                    "id": job, **expected, "source_commits": {"coordination-source": COMMIT},
                }))
            self.assertEqual((method, inputs), ("GET", None))
            self.assertEqual(path, f"/jobs/{job}")
            readback = deepcopy(self.manifest_jobs[job])
            if self.manifest_rows is not None and job.endswith("-history"):
                readback["release_publications"] = deepcopy(self.manifest_rows)
                return readback
            rows = [
                {"source_commit": COMMIT, "release_id": receipt["id"],
                 "manifest_sha256": receipt["result"]["manifest_sha256"],
                 "artifact_sha256": ARTIFACT, "previous_release": receipt["input"].get("previous_release")}
                for receipt in self.manifest_operations.values()
                if receipt["tool"] == "release.publish.v1" and receipt["job"]["id"] == job
            ]
            if rows:
                readback["release_publications"] = rows
            return readback
        if path == "/fixture-marker":
            self.assertEqual((method, inputs), ("GET", None))
            self.marker_reads += 1
            return {"value": self.marker}
        self.assertTrue(path.startswith("/jobs/installed-fixture-"), path)
        ident = path.split("/")[-1]
        if method == "GET":
            if ident not in self.fixture_jobs:
                raise missing(path)
            return deepcopy(self.fixture_jobs[ident])
        self.opens += 1
        self.assertEqual(inputs, {"receiver": "ascin.coordination", "job_type": "ascin.case.v1"})
        job = {"id": ident, **inputs, "source_commits": {"coordination-source": COMMIT}}
        self.fixture_jobs[ident] = job
        if self.lose_fixture:
            self.lose_fixture = False
            raise ConnectionError("lost fixture reply before the observation was retained")
        return deepcopy(job)

    def invoke(self, client, ident, job, tool, inputs=None):
        if ident.startswith("installed-manifests-"):
            if ident in self.manifest_operations:
                saved = self.manifest_operations[ident]
                self.assertEqual((saved["job"]["id"], saved["tool"], saved["input"]), (job, tool, inputs))
                return deepcopy(saved)
            result = None
            if tool == "release.publish.v1":
                self.assertEqual(inputs["check"], ident.rsplit("-", 1)[0] + "-check")
                self.assertEqual(inputs["build"], ident.rsplit("-", 1)[0] + "-build")
                previous = ident.removesuffix("-second") + "-first" if ident.endswith("-second") else None
                self.assertEqual(inputs.get("previous_release"), previous)
                result = {"release_id": ident, "manifest_sha256": hashlib.sha256(ident.encode()).hexdigest(),
                          "manifest": {"source": {"commit": COMMIT}, "artifact_sha256": ARTIFACT,
                                       "previous_release": previous}}
            saved = {"id": ident, "tool": tool, "job": {"id": job}, "input": inputs, "result": result}
            self.manifest_operations[ident] = deepcopy(saved)
            if ident.endswith("-second") and self.lose_manifest_reply:
                self.lose_manifest_reply = False
                raise ConnectionError("lost fixture publication reply after settlement")
            return saved
        if tool == "artifact.read.v1":
            return {"result": {"reference": inputs, "content": self.contents[inputs["invocation"]]}}
        assert tool == "artifact.put.v1"
        return {"result": self.put_artifact(job, ident, inputs["content"])}

    def put_artifact(self, job, ident, content):
        reference = ref(ident, content)
        self.contents[ident] = content
        self.save(job, ident, "artifact.put.v1", reference)
        return reference

    def save(self, job, ident, tool, value, **extra):
        self.receipts[ident] = {"id": ident, "job": {"id": job}, "tool": tool, "state": "succeeded",
                                "result": value, **extra}
        return entry(ident, tool, value)

    def occurrence(self, ident, body):
        context = retained_context(body)
        stage = context["stage"]
        job = "work-" + ident
        report, exports = "passed", []
        detail = stage + " complete"
        if stage == "Tester":
            recipe = encode({"schema": installed.SCHEMA, "steps": self.recipe_steps})
            self.recipe = self.put_artifact(job, "tester-recipe", recipe)
            self.regression = self.put_artifact(job, "tester-regression", "original baseline")
            failure = {"passed": False, "patch": None, "base": BASE, "regression": self.regression}
            exports = [entry(self.recipe["invocation"], "artifact.put.v1", self.recipe),
                       entry(self.regression["invocation"], "artifact.put.v1", self.regression),
                       self.save(job, "baseline-failure", "case.check.v1", failure)]
        if stage == "Coder":
            self.candidate_patch = self.put_artifact(job, "coder-patch", "candidate patch")
            self.checked = {"passed": True, "base": BASE, "commit": COMMIT, "tree": TREE,
                            "regression": self.regression, "patch": self.candidate_patch}
            exports = [entry(self.candidate_patch["invocation"], "artifact.put.v1", self.candidate_patch),
                       self.save(job, "coder-check", "case.check.v1", self.checked)]
        if stage == "Reviewer":
            contract = body["review_approval"]
            self.assertEqual(context["review_approval_ref"], ident)
            self.assertEqual(contract["fields"]["patch"]["equals"], self.candidate_patch)
            self.assertEqual(contract["fields"]["check"]["passing_check"]["regression"], self.regression)
            self.assertTrue(set(contract["receipts"]).issubset(body["evidence"]))
            self.assertNotIn("installed_tester", context)
            if "evidence_lookup" in context:
                self.assertEqual(context["evidence_lookup"]["section"], "reviewed/test-evidence")
                self.assertNotIn("Coder", context.get("history", {}))
            else:
                self.assertNotIn("detail", context["history"]["Coder"])
            detail = encode({"recipe_sha256": self.recipe["sha256"], "patch": self.candidate_patch,
                             "check": "review-check", "reason": "Checks the fresh disposable job's source pin."})
            exports = [self.save(job, "review-check", "case.check.v1", self.checked),
                       self.save(job, "supplemental-check", "case.check.v1",
                                 {**self.checked, "patch": None})]
            if self.omit_required_check:
                exports.pop(0)
        if stage == "Acceptor":
            observed = retained_context(body)["installed_verification"]["result"]
            self.assertEqual(observed["generation"], 9)
            self.assertEqual(observed["release"], "release-new")
            self.assertEqual(observed["artifact_sha256"], ARTIFACT)
            for reference in (observed["probe_result"], self.recipe):
                exports.append(entry("read-" + reference["invocation"], "artifact.read.v1",
                                     {"reference": reference, "content": self.contents[reference["invocation"]]}))
        return {"id": ident, "report_id": "report-" + ident, "state": "succeeded",
                "report": {"outcome": report, "detail": detail}, "exports": exports,
                "role": body["role"], "issue": body["issue"], "definition": body["definition"],
                "awaiting_owner": False, "continuation": None}

    def call(self, method, path, body=None):
        _, area, *parts = path.split("/")
        ident = parts[0] if parts else None
        if area == "assignments":
            return {"id":ident, "job":"work-" + ident, **deepcopy(self.assignments[ident])}
        if area == "occurrences" and method == "PUT":
            self.assignments[ident] = body
            result = self.occurrence(ident, body)
            self.occurrences[ident] = result
            return deepcopy(result)
        if area == "occurrences":
            return deepcopy(self.occurrences[ident])
        if area == "handoffs":
            self.handoffs.append(tuple(parts))
            return None
        if area == "jobs" and len(parts) == 2 and parts[1] == "cancel" and method == "GET":
            return {"job":ident, "cancelled":False}
        if area == "jobs" and method == "PUT":
            self.jobs[ident] = body
            return {"source_commits": {"coordination-source": COMMIT}}
        if area == "jobs" and ident == "flow-deployment":
            return {"receiver": "native-disposable"}
        if area == "invocations" and method == "GET":
            if ident not in self.receipts:
                raise missing(path)
            return deepcopy(self.receipts[ident])
        if area == "invocations" and body["tool"] == "coordination.preflight-build.v1":
            job = body["job"]
            self.assertEqual(self.jobs[job]["candidate"], "review-check")
            self.save(job, ident, body["tool"], {"passed": True, "commit": COMMIT, "diagnostic": ""},
                      artifact_sha256=ARTIFACT)
            self.receipts[ident]["job"]["candidate"] = "review-check"
            return deepcopy(self.receipts[ident])
        if area == "invocations":
            work = {"id": ident, "attempt": "attempt-" + ident, **body}
            self.work[body["tool"]] = work
            try:
                outcome = self.targets.run(work)
            except installed.HandoffError as error:
                return {"state": "failed", "detail": str(error)}
            self.save(body["job"], ident, body["tool"], outcome)
            return deepcopy(self.receipts[ident])
        raise AssertionError((method, path))

    def current(self):
        return self.db.execute("SELECT * FROM issues WHERE id=?", (self.issue,)).fetchone()

    def advance_to(self, stage):
        for _ in range(10):
            if self.current()["stage"] == stage:
                return
            self.flow.advance(self.current())
        self.fail("did not reach " + stage)

    def test_reviewer_routes_through_mediator_to_tester_and_back(self):
        original = self.occurrence
        sent = set()

        def route(ident, body):
            context = retained_context(body)
            result = original(ident, body)
            if context["stage"] == "Reviewer" and "asked" not in sent:
                sent.add("asked")
                result["report"].update(outcome="mediate", detail="Tester must confirm the recipe.")
            elif context["stage"] == "Mediator":
                result["report"]["detail"] = encode({"next_stage":"Tester","return_stage":"Reviewer",
                    "reason":"Confirm the existing recipe.", "work":"Verify the readback step.",
                    "evidence":["review-check"]})
            return result

        with patch.object(self, "occurrence", side_effect=route):
            self.advance_to("Reviewer")
            self.flow.advance(self.current())
            self.assertEqual(self.current()["stage"], "Mediator")
            self.flow.advance(self.current())
            self.assertEqual(self.current()["stage"], "Tester")
            self.flow.advance(self.current())
            self.assertEqual(self.current()["stage"], "Reviewer")
            step = retained_context(self.assignments[self.current()["parent"]])
            self.assertEqual(step["mediation_route"]["work"], "Verify the readback step.")
            self.flow.advance(self.current())
            self.assertEqual(self.current()["stage"], "Compile")

    def test_mediator_assigns_live_behavior_to_batch_acceptance(self):
        self.exercise_deferred_program(authored=False)

    def test_tester_program_and_utility_request_survive_individual_acceptance(self):
        self.exercise_deferred_program(authored=True)

    def test_tester_first_plan_reaches_receiver_and_individual_acceptance(self):
        self.exercise_deferred_program(authored=False, direct=True)

    def exercise_deferred_program(self, *, authored, direct=False):
        original = self.occurrence
        plan = {"criterion":"The originating thread receives a confirmed notice.",
                "reason":"The reviewed Flow runtime is installed during batch delivery.",
                "assertions":["scope-notice", "owner-resumed", "acceptance-notice"]}
        tool = "utility.match-observation.v1"
        requirements = [{"operation":"fixture","action":"owner-notice","kind":"acceptance"},
                        {"operation":"utility","tool":tool}]
        utility = {"utility":tool,"issue":self.issue,"assertion":"acceptance-notice",
                   "purpose":"Compare the delivered notice with its reviewed reference."}
        program = None
        definition = json.loads(self.current()["definition"])
        definition["batch_placement"] = True
        with self.db:
            self.db.execute("UPDATE issues SET definition=? WHERE id=?", (encode(definition), self.issue))
        first_tester = True
        mediator_report = None

        def route(ident, body):
            nonlocal first_tester, mediator_report, program
            context = retained_context(body)
            stage = context["stage"]
            if stage == "Acceptor" or stage == "Tester" and not first_tester:
                result = original(ident, mock_stage(body, "Scoper"))
            else:
                result = original(ident, body)
            if stage == "Tester":
                if first_tester:
                    first_tester = False
                    result["exports"] = [e for e in result["exports"] if e["id"] != self.recipe["invocation"]]
                    if direct:
                        result["report"].update(outcome="passed", detail=encode({"batch_acceptance":plan}))
                        mediator_report = result["report_id"]
                    else:
                        result["report"].update(outcome="mediate", detail="The installed operation is unavailable.")
                else:
                    self.assertEqual(context["batch_acceptance"]["plan"], plan)
                    self.assertEqual(context["installed_baseline"]["regression"], self.regression)
                    self.assertEqual(context["tester_evidence"]["retained"], {"context":"installed_baseline"})
                    self.assertEqual(context["tester_evidence"]["current_report"],
                                     {"scope":"current-job","state":"succeeded",
                                      "retained_references_are_exports":False})
                    self.assertNotIn("export exactly one additional artifact", context["instruction"])
                    if authored:
                        # This sentinel would fail immediately if an individual gate ran it.
                        program = self.put_artifact("work-"+ident,"deferred-notice-program",
                            "raise AssertionError('This evidence is due on the combined build.')\n")
                        result["exports"].append(entry(program["invocation"],"artifact.put.v1",program))
                        result["report"]["detail"] = encode({"program":program["invocation"],
                            "program_requirements":requirements,"utility_requests":[utility]})
            if stage == "Mediator":
                result["report"]["detail"] = encode({"batch_acceptance":plan})
                mediator_report = result["report_id"]
            if stage == "Reviewer":
                report = json.loads(result["report"]["detail"])
                report.pop("recipe_sha256")
                report["batch_plan"] = mediator_report
                if authored:
                    obligation = body["review_approval"]["batch_acceptance"]
                    self.assertEqual(obligation["program"],program)
                    self.assertEqual(obligation["program_requirements"],requirements)
                    result["exports"].append(entry("read-tester-program","artifact.read.v1",
                        {"reference":program, "content":self.contents[program["invocation"]]}))
                    report.update(program_sha256=program["sha256"],
                                  program_requirements_sha256=hashlib.sha256(encode(requirements).encode()).hexdigest())
                result["report"]["detail"] = encode(report)
            if stage == "Acceptor":
                proof = retained_context(body)["installed_verification"]["result"]["probe_result"]
                result["exports"] = [entry("proof-read","artifact.read.v1",
                    {"reference":proof, "content":self.contents[proof["invocation"]]})]
            self.save("work-"+ident,result["report_id"],"case.report.v1",result["report"])
            return result

        with patch.object(self, "occurrence", side_effect=route):
            self.advance_to("Reviewer")
            self.flow.advance(self.current())
            self.assertEqual(self.current()["stage"], "Compile")
            review = self.assignments[self.current()["parent"]]["review_approval"]
            self.assertIsNone(review["recipe"])
            self.assertEqual(review["fields"]["batch_plan"], {"equals": mediator_report})
            if direct:
                self.assertNotIn("Mediator", [r["stage"] for r in self.flow.describe(self.current())["steps"]])
                self.assertEqual(set(review["fields"]), {"batch_plan", "patch", "check", "reason"})
            self.advance_to("Deploy")
            self.flow.advance(self.current())
            self.flow.advance(self.current())
            self.assertEqual(self.current()["stage"], "Acceptor")
            self.flow.advance(self.current())
            self.assertEqual(self.current()["state"], "eligible")
        proof = next(r["result"] for r in self.receipts.values() if r["tool"] == "maintenance.observe.v1")
        self.assertIsNone(proof["installed_checks"]["recipe"])
        self.assertEqual(proof["installed_checks"]["batch_acceptance"]["plan"], plan)
        self.assertEqual([step["id"] for step in proof["api_evidence"]], ["serving-generation"])
        if authored:
            obligation = proof["installed_checks"]["batch_acceptance"]
            self.assertEqual((obligation["program"],obligation["program_requirements"],obligation["utility_requests"]),
                             (program,requirements,[utility]))

    def test_reviewer_assignment_keeps_old_brief_and_contract_after_restart(self):
        definition = json.loads(self.current()["definition"])
        definition["steps"]["Reviewer"]["brief_revision"] = "reviewer.flow.v2"
        with self.db:
            self.db.execute("UPDATE issues SET definition=? WHERE id=?", (encode(definition), self.issue))
        original = self.occurrence
        admitted = []

        def route(ident, body):
            self.assertEqual(body["brief_revision"], "reviewer.flow.v2")
            admitted.append((ident, deepcopy(body)))
            if len(admitted) == 1:
                return {"state": "running"}
            return original(ident, body)

        self.advance_to("Reviewer")
        pending = self.current()
        with patch.object(self, "occurrence", side_effect=route):
            self.flow.advance(pending)
            updated = deepcopy(definition)
            updated["steps"]["Reviewer"]["brief_revision"] = "reviewer.flow.v3"
            with closing(open_store(self.root / "flow.sqlite")) as reopened:
                restarted = Flow(reopened, self, None, updated, self, self)
                restarted.advance(self.current())
                status = restarted.describe(self.current())
        self.assertEqual(admitted[0], admitted[1])
        self.assertEqual(status["role_briefs"]["Reviewer"], "reviewer.flow.v2")
        self.assertEqual(status["case_sources"]["review_approvals"], [admitted[0][0]])
        self.assertEqual(self.current()["stage"], "Compile")

    def test_fresh_handoff_and_interrupted_effects(self):
        self.advance_to("Deploy")
        compile_step = self.db.execute("SELECT result FROM steps WHERE stage='Compile'").fetchone()
        prepared = json.loads(compile_step["result"])["observed"]["preparation"]
        self.assertEqual(prepared["checks"]["original"]["baseline"], "baseline-failure")
        self.assertEqual(prepared["checks"]["recipe"], self.recipe)
        self.assertEqual(prepared["checks"]["artifact_sha256"], ARTIFACT)

        self.lose_install = True
        with self.assertRaises(TimeoutError):
            self.flow.advance(self.current())
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Verify")
        self.assertEqual(self.installs, 1)

        self.lose_fixture = True
        with self.assertRaises(ConnectionError):
            self.flow.advance(self.current())
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Acceptor")
        self.assertEqual(self.opens, 1)
        verification = self.work["maintenance.observe.v1"]
        settled = self.receipts[verification["id"]]["result"]
        self.assertEqual(settled["target_hub"], "hub-fixture")
        reads = self.marker_reads
        self.assertEqual(self.targets.run(verification), settled)
        self.assertEqual(self.marker_reads, reads)
        self.assertEqual(self.opens, 1)
        self.assertNotIn((settled["probe_result"]["invocation"], "flow-acceptor"), self.handoffs)
        self.flow.advance(self.current())
        self.assertEqual(self.current()["state"], "eligible")

    def test_verify_requires_the_vm_instance_named_by_deployment(self):
        self.advance_to("Acceptor")
        work = self.work["maintenance.observe.v1"]
        result = self.receipts[work["id"]]["result"]
        deployment = self.receipts[work["input"]["deployment_receipt"]]["result"]
        identity = {"image_sha256":"d"*64, "instance":"vm-one"}
        deployed = {**deployment, "disposable_vm":identity}
        observed = {**result, "disposable_vm":identity}
        checks = deployment["installed_checks"]
        self.assertTrue(installed.operation_match(observed, deployed, checks))
        self.assertFalse(installed.operation_match(result, deployed, checks))
        foreign = {**identity, "instance":"vm-two"}
        self.assertFalse(installed.operation_match({**observed,"disposable_vm":foreign}, deployed, checks))

        def inspect_inside_guest(operation, expected):
            self.assertEqual(operation, "inspect")
            self.assertNotIn("disposable_vm", expected)
            self.assertEqual(expected["release"], deployed["release"])
            self.assertEqual(expected["artifact_sha256"], deployed["artifact_sha256"])
            return {"serving":True}

        guest = SimpleNamespace(verify_instance=lambda:identity, rpc=inspect_inside_guest)
        with patch.object(self.targets, "vm", return_value=guest):
            self.assertEqual(native.NativeTargets.inspect(self.targets, None, deployed), (guest, {"serving":True}))
            for receipt in ({"fresh_target":"slot"}, {**deployed,"disposable_vm":foreign}):
                with self.assertRaisesRegex(ValueError, "different disposable instance"):
                    native.NativeTargets.inspect(self.targets, None, receipt)
        with patch.object(self.targets, "vm", return_value=None):
            with self.assertRaisesRegex(ValueError, "original disposable reservation"):
                native.NativeTargets.inspect(self.targets, None, deployed)

    def enable_manifest_history_fixture(self):
        self.targets.disposable.installed_reads[installed.MANIFEST_HISTORY] = {"prepare": True}
        self.recipe_steps = [
            {"id": "history", "operation": installed.MANIFEST_HISTORY,
             "field": "history_matches_publications", "equals": True},
            {"id": "empty", "operation": installed.MANIFEST_HISTORY,
             "field": "empty_history", "equals": True},
        ]

    def test_suite_proof_must_be_inspected_by_test_acceptor(self):
        self.advance_to("Verify")
        row = self.db.execute("SELECT position,result FROM steps WHERE stage='Deploy'").fetchone()
        deployment = json.loads(row["result"])
        suite = {"check":"settled-suite","release":"release-new","artifact_sha256":ARTIFACT,
                 "commit":COMMIT,"build":deployment["observed"]["installed_checks"]["build"]}
        deployment["observed"]["suite"] = suite
        self.receipts[deployment["id"]]["result"]["suite"] = suite
        with self.db:
            self.db.execute("UPDATE steps SET result=? WHERE position=?",
                            (encode(deployment),row["position"]))
        self.flow.advance(self.current())
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Acceptor")
        self.assertIn("passing suite receipt",self.current()["detail"])
        original = self.occurrence
        def with_suite(ident, body):
            result = original(ident,body)
            context = retained_context(body)
            self.assertEqual(context["reviewed_release_suite"],suite)
            result["exports"].append(entry("inspect-suite","receipt.inspect.v1",
                {"id":"settled-suite","state":"succeeded","tool":"coordination.check.v1"}))
            return result
        with patch.object(self,"occurrence",side_effect=with_suite):
            self.flow.advance(self.current())
        self.assertEqual(self.current()["state"], "eligible")

    def test_manifest_history_creates_and_reuses_its_own_receipts(self):
        self.enable_manifest_history_fixture()
        self.advance_to("Verify")
        self.lose_manifest_reply = True
        with self.assertRaises(ConnectionError):
            self.flow.advance(self.current())
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Acceptor")
        verification = self.work["maintenance.observe.v1"]
        result = self.receipts[verification["id"]]["result"]
        history, empty = result["api_evidence"]
        self.assertEqual([history["observed"], empty["observed"]], [True, True])
        self.assertEqual(len(history["fixture_publications"]), 2)
        self.assertEqual(empty["fixture_publications"], [])
        self.assertNotEqual(history["fixture_job"], empty["fixture_job"])
        self.assertEqual(len(self.manifest_jobs), 2)
        self.assertCountEqual([r["tool"] for r in self.manifest_operations.values()], [
            "coordination.check.v1", "coordination.build.v1", "release.publish.v1", "release.publish.v1",
        ])
        self.assertEqual(self.targets.run(verification), result)
        self.flow.advance(self.current())
        self.assertEqual(self.current()["state"], "eligible")

    def test_manifest_history_rejects_missing_duplicate_or_wrong_revision(self):
        self.enable_manifest_history_fixture()
        api = SimpleNamespace(call=self.fixture_call)
        state = {"hub": "hub-fixture", "schema_version": 37}
        deployment = {"commit": COMMIT}
        field = "history_matches_publications"
        matched, job_id, expected = self.targets.manifest_history(api, state, deployment, field)
        self.assertTrue(matched)
        for rows in ([], [expected[0]] * 2, [{**expected[0], "source_commit": BASE}, expected[1]],
                     [expected[0], {**expected[1], "previous_release": None}]):
            with self.subTest(rows=rows):
                self.manifest_rows = rows
                self.assertEqual(self.targets.manifest_history(api, state, deployment, field),
                                 (False, job_id, expected))
        self.manifest_operations[expected[0]["release_id"]]["result"]["manifest"]["source"]["commit"] = BASE
        with self.assertRaisesRegex(installed.HandoffError, "Deployer.*fixture job or source"):
            self.targets.manifest_history(api, state, deployment, field)

    def test_changed_package_declines_before_observation(self):
        self.advance_to("Verify")
        directory, = self.local.iterdir()
        (directory / "recipe.json").write_text('{"changed":"after review"}')
        before = self.inspections
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Reviewer")

        self.assertIn("reviewed digest", self.current()["detail"])
        self.assertEqual(self.inspections, before)
        self.assertEqual(self.opens, 0)

    def test_repeated_coder_reexport_routes_to_mediator(self):
        report = self.occurrence

        def substitute_regression(ident, body):
            result = report(ident, body)
            if retained_context(body)["stage"] == "Coder":
                for item in result["exports"]:
                    if item["tool"] == "case.check.v1":
                        original = item["result"]["regression"]
                        item["result"]["regression"] = {**original, "invocation":"identical-copy"}
            return result

        self.occurrence = substitute_regression
        self.advance_to("Coder")
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Coder")
        self.assertIn("preserve the original receipt", self.current()["detail"])
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Mediator")
        rows = self.db.execute("SELECT result FROM steps WHERE stage='Coder' ORDER BY position").fetchall()
        first, second = (json.loads(row["result"]) for row in rows)
        for rejected in (first, second):
            failure = rejected["installed_handoff_rejection"]
            self.assertEqual(failure["expected_regression"], self.regression)
            self.assertEqual(failure["retained_patches"], [self.candidate_patch])
            self.assertNotIn("installed_patch", rejected)
        self.assertEqual(second["mediation_resume"], "Coder")

    def test_unenrolled_operation_mediates_before_install(self):
        self.recipe_steps[-1]["operation"] = "fixture.unenrolled.v1"
        self.advance_to("Deploy")
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Mediator")
        self.assertIn("unenrolled operation", self.current()["detail"])
        self.assertEqual(self.installs, 0)
        self.assertEqual(self.opens, 0)

        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Tester")
        context = retained_context(self.assignments[self.current()["parent"]])
        self.assertIn("unenrolled operation", context["handoff_failure"])
        self.assertEqual(context["installed_baseline"]["baseline"], "baseline-failure")


    def test_missing_required_review_check_returns_to_reviewer(self):
        self.omit_required_check = True
        self.advance_to("Reviewer")
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Reviewer")
        self.assertIn("current independent passing check", self.current()["detail"])
        self.assertEqual(self.installs, 0)

    def test_behavior_failure_keeps_probe_evidence_and_returns_to_coder(self):
        self.advance_to("Verify")
        self.marker = "wrong-marker"
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Coder")
        self.assertIn("Installed behavior differed", self.current()["detail"])
        recorded = self.receipts[self.work["maintenance.observe.v1"]["id"]]["result"]
        self.assertFalse(recorded["passed"])
        self.assertEqual(recorded["api_evidence"][0]["observed"], self.marker)
        self.assertIn(recorded["probe_result"]["invocation"], self.contents)

    def test_unsupported_contract_does_not_fall_back_to_local_policy(self):
        self.advance_to("Deploy")
        candidate = self.receipts["review-check"]
        assignment = self.assignments[candidate["job"]["id"].removeprefix("work-")]
        context = retained_context(assignment)
        context["installed_check_contract"] = "unsupported"
        if "individual_context" not in assignment:
            assignment["instructions"] = encode(context)
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Reviewer")
        self.assertIn("unsupported installed-check contract", self.current()["detail"])
        self.assertEqual(self.installs, 0)
        self.assertEqual(self.marker_reads, 0)

    def test_missing_individual_control_fails_closed_before_install(self):
        self.advance_to("Deploy")
        candidate = self.receipts["review-check"]
        assignment = self.assignments[candidate["job"]["id"].removeprefix("work-")]
        self.assertIn("individual_context", assignment)
        del assignment["individual_context"]
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Reviewer")
        self.assertIn("malformed installed-check instructions", self.current()["detail"])
        self.assertEqual(self.installs, 0)

    def test_malformed_final_step_declines_before_install(self):
        self.recipe_steps[-1]["path"] = "/jobs/arbitrary"
        self.advance_to("Deploy")
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Tester")
        self.assertIn("Each step needs", self.current()["detail"])
        self.assertEqual(self.installs, 0)
        self.assertEqual(self.opens, 0)


    def enable_rehearsal(self, actor="participant:fixture-owner"):
        self.issue = rehearsal.PREFIX + "0123456789abcdef"
        self.marker = rehearsal.MARKER
        self.recipe_steps = deepcopy(rehearsal.RECIPE["steps"])
        self.flow.definition["handoff_rehearsal"] = True
        self.targets.rehearsal = rehearsal.ReceiverRehearsal(self, self.db, "fixture-owner")
        self.flow.start_issue({"id": self.issue, "job": "intake", "input": {"request": rehearsal.BRIEF}})
        self.save("intake", self.issue, "flow.start.v1", {"issue": self.issue}, caller=actor)

    def test_live_driver_protocol_uses_real_dispatch_paths_with_fixture_io(self):
        self.enable_rehearsal()
        self.advance_to("RehearsalTamper")
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Deploy")
        self.assertEqual(self.installs, 0)
        self.assertEqual(self.inspections, 0)
        with self.assertRaisesRegex(TimeoutError, "install reply"):
            self.flow.advance(self.current())
        self.flow.advance(self.current())
        with self.assertRaisesRegex(TimeoutError, "fixture reply"):
            self.flow.advance(self.current())
        self.flow.advance(self.current())
        self.flow.advance(self.current())
        self.assertEqual(self.current()["state"], "accepted")
        proof = rehearsal.assert_completed(self.flow.describe(self.current()))
        self.assertEqual(proof["artifact_sha256"], ARTIFACT)
        self.assertEqual(self.installs, 1)
        self.assertEqual(self.opens, 1)

    def test_receiver_retains_the_original_target_observation_after_failure(self):
        self.advance_to("Deploy")
        self.flow.advance(self.current())
        work = self.work["maintenance.deploy.v1"]
        baseline = {"schema_version": 37, "generation": 8, "release_id": "release-old"}
        self.journal(baseline, {})
        self.installs = 0
        (self.host / "host.json").write_text(encode({"port": 12345, "host_id": "fixture-disposable"}))
        (self.host / "service.token").write_text("fixture")
        calls = []

        def claim(method, path, body=None):
            if method == "POST":
                return work
            self.assertEqual(path, "/outcomes/" + work["id"])
            calls.append(body)

        def hub(*_):
            selected = native.read(self.host / "journal.json")["selected"]
            return {"hub": "fixture-hub", "release": selected["release_id"],
                    "generation": selected["generation"], "schema_version": selected["schema_version"],
                    "draining": False}

        receiver = SimpleNamespace(call=claim)
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE deliveries(id TEXT PRIMARY KEY, attempt TEXT, outcome TEXT)")
            with patch.object(native, "Client", return_value=SimpleNamespace(call=hub)), patch.object(
                    self.targets, "inspect", side_effect=ValueError("Installed observation unavailable.")):
                native.cycle(db, receiver, self.targets)
                native.cycle(db, receiver, self.targets)

        self.assertEqual(self.installs, 1)
        self.assertEqual(calls[0], calls[1])
        evidence = calls[0]["outcome"]["target_evidence"]
        self.assertEqual(calls[0]["outcome"]["error"], "Installed observation unavailable.")
        self.assertEqual(evidence["phase"], "observation")
        self.assertEqual(evidence["before"]["serving"]["generation"], 8)
        self.assertEqual(evidence["after"]["serving"]["generation"], 9)
        self.assertEqual(evidence["after"]["transaction"]["phase"], "confirmed")

    def test_release_check_replay_and_authorized_retry(self):
        from native_release import release_check_id
        published = {}
        def lookup(method, path):
            self.assertEqual((method, path), ("GET", "/releases/release-candidate"))
            if not published:
                raise HTTPError(path, 404, "unknown release", None, None)
            return published

        operator = SimpleNamespace(call=lookup)
        first = release_check_id(operator, "release-candidate", "deploy-one")
        self.assertEqual(first, release_check_id(operator, "release-candidate", "deploy-one"))
        second = release_check_id(operator, "release-candidate", "deploy-two")
        self.assertNotEqual(first, second)
        published["manifest"] = {"check":second}
        self.assertEqual(second, release_check_id(operator, "release-candidate", "deploy-three"))

    def test_prepare_failure_retains_the_exact_release_check_across_receiver_replay(self):
        self.advance_to("Deploy")
        self.flow.advance(self.current())
        work = self.work["maintenance.deploy.v1"]
        # The in-process Flow fixture performs delivery while generating work.
        # Rewind only this fixture's native package to rehearse a failed prepare.
        shutil.rmtree(self.local)
        self.journal({"schema_version":37, "generation":8, "release_id":"release-old"}, {})
        self.installs = 0
        completions = []
        receiver = SimpleNamespace(call=lambda method, path, body=None:
                                   work if method == "POST" else completions.append(body))
        def failed_package(*args, **kwargs):
            check = native.ReleaseCheckFailed({"id":"failed-suite", "detail":"failed utility enrollment check"})
            raise ValueError(str(check)) from check
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE deliveries(id TEXT PRIMARY KEY, attempt TEXT, outcome TEXT)")
            with patch.object(self.targets.disposable, "package", side_effect=failed_package) as package:
                cursor = "waiting-for-capacity"
                cursor = native.cycle(db, receiver, self.targets, cursor)
                self.assertEqual(cursor, "waiting-for-capacity")
                self.assertEqual(native.cycle(db, receiver, self.targets, cursor), cursor)
        package.assert_called_once()
        self.assertEqual(self.installs, 0)
        self.assertEqual(completions[0], completions[1])
        evidence = completions[0]["outcome"]["target_evidence"]
        self.assertEqual(evidence["phase"], "preparation")
        self.assertEqual(evidence["release_check"], "failed-suite")
        self.assertEqual(evidence["before"], evidence["after"])

    def test_other_owner_cannot_run_fixture_challenge(self):
        self.enable_rehearsal("participant:other-owner")
        self.advance_to("RehearsalTamper")
        self.flow.advance(self.current())
        self.assertEqual(self.current()["stage"], "Deployer")
        self.assertIn("enrolled fixture owner", self.current()["detail"])
        self.assertEqual(self.installs, 0)


class SourceRegressionLedger(unittest.TestCase):
    def test_exact_reviewed_candidate_retains_original_and_supplemental_checks(self):
        original = {"base": BASE, "regression": ref("original", "original")}
        patch_ref = ref("patch", "patch")
        recipe = ref("recipe", "recipe")
        checked = {"base": BASE, "commit": COMMIT, "tree": TREE, "patch": patch_ref,
                   "passed": True, "regression": original["regression"]}
        supplemental = ref("supplemental", "supplemental")
        reviewer = {"id":"reviewer", "report_id":"review-report", "report":{"detail":encode({
            "recipe_sha256":recipe["sha256"], "patch":patch_ref, "check":"original-check", "reason":"scope"})},
            "exports":[entry("original-check", "case.check.v1", checked),
                       entry("supplemental-check", "case.check.v1", {**checked,"regression":supplemental}),
                       entry("candidate-check", "case.check.v1", {**checked,"patch":None,"base":COMMIT, "regression":supplemental}),
                       entry("other-patch", "case.check.v1", {**checked,"patch":ref("other", "other")}),
                       entry("failed", "case.check.v1", {**checked,"passed":False})]}
        checks, candidate = installed.reviewed(reviewer, original,
            {"id":"tester", "report_id":"tester-report"},recipe,patch_ref)
        self.assertEqual(checks["source_regressions"], [
            {"check":"candidate-check", "regression":supplemental},
            {"check":"original-check", "regression":original["regression"]},
            {"check":"supplemental-check", "regression":supplemental}])
        self.assertEqual(candidate["commit"], COMMIT)


if __name__ == "__main__":
    unittest.main(verbosity=2)
