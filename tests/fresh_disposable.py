"""Isolated two-slot lifecycle fixture with an in-process service boundary.

Run with python3 tests/fresh_disposable.py. This fixture binds real loopback
listeners and owns only temporary storage. Systemd acknowledgements and Core
API grants are controlled locally so faults can be replayed.
"""
from contextlib import closing
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"flow"))
import fresh_disposable as disposable
import installed_checks as installed
from ascin_flow import Flow, open_store
from native_receiver import NativeTargets, cycle
from runtime_install import read
from utility_enrollment import DISPOSABLE_VALIDATOR, Enrollment, prepare_registry

CASES = {"case-a":"reviewed-publication-a", "case-b":"reviewed-publication-b",
         "case-c":"reviewed-publication-c"}
REGISTRY = [{"id":"utility.match-observation.v1",
             "definition":{"input":{"left":"case-a","right":"case-a"},"expected":True}}]


class TargetHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        host = self.server.target
        body = (host/"datasets"/"candidate.json").read_bytes()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Lifecycle(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.pool_root, self.template, self.prod = [self.root/name for name in ("pool", "template", "prod")]
        for path in (self.pool_root, self.template/"bootstrap", self.prod):
            path.mkdir(parents=True)
        (self.prod/"approval.pub").write_bytes(b"production")
        self.key = self.root/"fixture-signer"
        self.key.write_bytes(b"fixture reference")
        with closing(socket.socket()) as first, closing(socket.socket()) as second:
            for sock in (first, second):
                sock.bind(("127.0.0.1", 0))
            self.ports = [listener.getsockname()[1] for listener in (first, second)]
        self.serving = {}
        self.keep_serving = set()
        command = patch("fresh_disposable.subprocess", SimpleNamespace(
            check_output=self.command, run=self.systemd, SubprocessError=RuntimeError))
        command.start()
        self.addCleanup(command.stop)

    def command(self, args, **kwargs):
        if args[0] == "openssl":
            return b"disposable"
        if args[0] == "systemd-escape":
            return args[-1].name+".service\n"
        raise AssertionError(args)

    def systemd(self, args, **kwargs):
        if args[3] == "stop":
            unit = args[-1]
            if unit not in self.keep_serving and unit in self.serving:
                server, worker = self.serving.pop(unit)
                server.shutdown()
                server.server_close()
                worker.join()
            return SimpleNamespace(returncode=0)
        if args[3] != "show":
            raise AssertionError(args)
        active = args[-1] in self.serving
        return SimpleNamespace(stdout=("MainPID=1\nControlPID=0\nActiveState=active\n" if active else
                                       "MainPID=0\nControlPID=0\nActiveState=inactive\n"))

    def pool(self):
        config = {"root":self.pool_root, "approval_key":self.key, "ports":self.ports}
        return disposable.Pool(config, self.template, self.prod, self.root)

    def test_rehearsal_peer_requires_and_protects_its_parent_lease(self):
        pool = self.pool()
        batch = pool.reserve("batch","composed",purpose="batch")
        with self.assertRaisesRegex(ValueError,"active batch reservation"):
            pool.reserve("peer","reviewed-release",purpose="rehearsal-peer",parent="missing")
        peer = pool.reserve("peer","reviewed-release",purpose="rehearsal-peer",parent=batch.name)
        self.assertEqual(pool.reserve("peer","reviewed-release",purpose="rehearsal-peer",
                                      parent=batch.name,expected_slot=peer.name),peer)
        with self.assertRaises(disposable.CapacityUnavailable):
            pool.reserve("next","reviewed-release",purpose="rehearsal-peer",parent=batch.name)
        with self.assertRaises(disposable.ResetPending):
            pool.release("batch","composed")
        with self.assertRaisesRegex(ValueError,"exact disposable reservation"):
            pool.release("peer","reviewed-release")
        reset = pool.release("peer","reviewed-release",parent=batch.name)
        self.assertTrue(reset["released"])
        self.assertEqual(pool.release("peer","reviewed-release",parent=batch.name),reset)
        self.assertTrue(pool.release("batch","composed")["released"])

    def test_vm_reset_rejects_changed_identity_and_recovers_after_directory_removal(self):
        from disposable_vm import Guest
        from runtime_install import atomic_record
        vm_root=self.root/"guests"
        vm_root.mkdir(mode=0o700)
        image=self.root/"image"
        image.write_bytes(b"image")
        vm={"root":str(vm_root),"image":str(image),"image_sha256":sha256(b"image").hexdigest()}
        config={"root":self.pool_root,"approval_key":self.key,"ports":self.ports,"vm":vm}
        pool=disposable.Pool(config,self.template,self.prod,self.root)
        host=pool.reserve("case-a",CASES["case-a"])
        target=pool.vm(host)
        target.guest.folder.mkdir()
        identity={"instance":"first","image_sha256":vm["image_sha256"]}
        atomic_record(host/"vm-instance.json",identity)
        atomic_record(target.guest.folder/"vm.json",{**identity,"instance":"other","port":34567})
        with self.assertRaisesRegex(ValueError,"identity has changed"):
            pool.release("case-a",CASES["case-a"])
        self.assertTrue(target.guest.folder.exists())
        atomic_record(target.guest.folder/"vm.json",{**identity,"port":45678})
        with patch.object(Guest,"systemd",return_value={"LoadState":"not-found"}):
            reset=pool.release("case-a",CASES["case-a"])
        self.assertEqual(reset["instance"],identity)
        self.assertFalse(host.exists())
        self.assertFalse(target.guest.folder.exists())
        atomic_record(pool.release_record(host.name),{**reset,"released":False})
        with patch.object(Guest,"systemd",return_value={"LoadState":"not-found"}):
            self.assertEqual(pool.release("case-a",CASES["case-a"]),reset)

    def test_new_deploy_retry_can_follow_rolled_back_flow_without_reopening_the_old_attempt(self):
        from runtime_install import atomic_record
        from slot_runtime import SlotRuntime
        slot=SlotRuntime(self.pool_root/("case-"+"a"*36),"fixture-hub")
        slot.root.mkdir(parents=True)
        first=slot.activation_request("signed-core","deploy-one")
        self.assertEqual(first,slot.activation_request("signed-core","deploy-one"))
        atomic_record(slot.root/("activation-"+first+".json"),{"phase":"rolled-back"})
        self.assertNotEqual(first,slot.activation_request("signed-core","deploy-two"))
        legacy=slot.root/"activation-signed-core.json"
        atomic_record(legacy,{"phase":"switching"})
        self.assertEqual(slot.activation_request("signed-core","deploy-two"),"signed-core")
        atomic_record(legacy,{"phase":"rolled-back"})
        self.assertNotEqual(slot.activation_request("signed-core","deploy-two"),"signed-core")

    def start(self, host, issue):
        cfg = read(host/"host.json")
        (host/"scratch").mkdir()
        (host/"scratch"/"marker").write_text(issue)
        evidence = {"case":issue, "publication":CASES[issue], "slot":host.name,
                    "schema":1, "artifact_sha256":sha256(issue.encode()).hexdigest()}
        (host/"datasets"/"candidate.json").write_text(json.dumps(evidence))
        server = ThreadingHTTPServer(("127.0.0.1", cfg["port"]), TargetHandler)
        server.target = host
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval":.02}, daemon=True)
        self.serving[cfg["unit"]] = (server, worker)
        self.addCleanup(self.systemd, ["systemctl","--user","--no-ask-password","stop",cfg["unit"]])
        worker.start()
        return evidence

    def observe(self, host):
        with urlopen("http://127.0.0.1:"+str(read(host/"host.json")["port"]), timeout=2) as response:
            return json.load(response)

    def test_two_serving_cases_hold_capacity_until_stop_and_reset_are_verified(self):
        pool = self.pool()
        a = pool.reserve("case-a", CASES["case-a"])
        b = pool.reserve("case-b", CASES["case-b"])
        a_install = self.start(a, "case-a")
        b_install = self.start(b, "case-b")
        config, reservation = read(a/"host.json"), read(a/"reservation.json")
        private = a/"flow"/"utility-enrollment"
        private.mkdir(parents=True)
        (private/"approval.pem").write_text("fixture-private-trust")
        external = self.root/"case-a-proof.json"
        proof = {**a_install, "verification":"prior-verify", "acceptance":"prior-acceptance"}
        external.write_text(json.dumps(proof))
        self.assertEqual(self.observe(a), a_install)
        self.assertEqual(self.observe(b), b_install)
        self.assertNotEqual(a_install["artifact_sha256"], b_install["artifact_sha256"])
        self.assertEqual(((a/"scratch"/"marker").read_text(), (b/"scratch"/"marker").read_text()),
                         ("case-a","case-b"))
        with self.assertRaises(disposable.CapacityUnavailable):
            pool.reserve("case-c", CASES["case-c"])

        replay = self.pool()
        self.assertEqual(replay.reserve("case-a", CASES["case-a"], expected_slot=a.name), a)
        self.assertEqual(read(a/"host.json"), config)
        self.assertEqual(read(a/"reservation.json"), reservation)
        self.assertEqual(self.observe(a), a_install)
        self.assertEqual(read(external), proof)

        unit = config["unit"]
        self.keep_serving.add(unit)
        try:
            with self.assertRaises(disposable.ResetPending):
                replay.release("case-a", CASES["case-a"])
            self.assertEqual(self.observe(a), a_install)
            self.assertFalse(read(replay.release_record(a.name))["released"])
            with self.assertRaises(disposable.CapacityUnavailable):
                self.pool().reserve("case-c", CASES["case-c"])
        finally:
            self.keep_serving.remove(unit)

        real_remove = disposable.shutil.rmtree
        def interrupted(path, *args, **kwargs):
            if path != a:
                return real_remove(path, *args, **kwargs)
            (a/"host.json").unlink()
            (a/"reservation.json").unlink()
            raise OSError("simulated interruption during deletion")
        with patch("fresh_disposable.shutil.rmtree", side_effect=interrupted):
            with self.assertRaises(disposable.ResetPending):
                replay.release("case-a", CASES["case-a"])
        retry = self.pool()
        self.assertIn("case-a", [allocation["issue"] for allocation in retry.reservations()])
        with self.assertRaises(disposable.CapacityUnavailable):
            retry.reserve("case-c", CASES["case-c"])
        self.assertEqual(self.observe(b), b_install)
        released = retry.release("case-a", CASES["case-a"])
        self.assertEqual((released["slot"], released["port"], released["baseline"]),
                         (a.name, config["port"], "empty"))
        self.assertFalse(a.exists())
        self.assertFalse(private.exists())
        self.assertEqual(read(external), proof)

        c = retry.reserve("case-c", CASES["case-c"])
        self.assertEqual(read(c/"host.json")["port"], config["port"])
        self.assertEqual(list((c/"datasets").iterdir()), [])
        self.assertFalse((c/"scratch").exists())
        self.assertFalse((c/"flow").exists())
        c_install = self.start(c, "case-c")
        self.assertEqual(self.pool().release("case-a", CASES["case-a"]), released)
        self.assertEqual(self.observe(c), c_install)
        self.assertEqual(self.observe(b), b_install)
        with self.assertRaises(ValueError):
            retry.reserve("case-a", CASES["case-a"], expected_slot=a.name)

    def test_receiver_defers_capacity_and_keeps_original_attempt(self):
        pool = self.pool()
        pool.reserve("case-a", CASES["case-a"])
        pool.reserve("case-b", CASES["case-b"])
        deploy = {"id":"case-c-deploy", "attempt":"original", "tool":"maintenance.deploy.v1"}
        release = {"id":"case-a-reset","attempt":"release", "tool":"maintenance.release-disposable.v1"}
        settled = {}

        def call(method, path, body=None):
            if method == "POST":
                if path == "/claim":
                    return deploy
                if path == "/claim?after=case-c-deploy":
                    return release if release["id"] not in settled else None
            if method == "PUT":
                settled[path.removeprefix("/outcomes/")] = body
                return None
            raise AssertionError((method, path))

        def run(work, recovery=None):
            if work == release:
                return pool.release("case-a", CASES["case-a"])
            return {"slot":pool.reserve("case-c", CASES["case-c"]).name}

        receiver = SimpleNamespace(call=call)
        targets = SimpleNamespace(run=run, batch=None)
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE deliveries(id TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome TEXT NOT NULL)")
            after = cycle(db, receiver, targets)
            self.assertEqual(after, deploy["id"])
            self.assertEqual(settled, {})
            after = cycle(db, receiver, targets, after)
            self.assertEqual(settled[release["id"]]["outcome"]["baseline"], "empty")
            after = cycle(db, receiver, targets, after)
            self.assertIsNone(after)
            cycle(db, receiver, targets, after)
            self.assertEqual(settled[deploy["id"]]["attempt"], "original")

    def test_registry_checks_use_exact_slot_grants_and_late_readiness_reuses_evidence(self):
        pool = self.pool()
        host = pool.reserve("case-a", CASES["case-a"])
        b = pool.reserve("case-b", CASES["case-b"])
        b_install = self.start(b, "case-b")
        state = {"hub":host.name, "generation":1, "release":"release-a", "draining":False,
                 "tool_approval_sha256":"fixture-fingerprint"}
        operations = {}

        def api_call(method, path, inputs=None):
            if method == "GET":
                self.assertEqual(path, "/hub")
                return state
            self.assertEqual(method, "PUT")
            self.assertEqual(operations.setdefault(path, inputs), inputs)
            return None

        admin = SimpleNamespace(call=api_call)
        enrolled = Enrollment(admin, admin, self.key)
        recipe = {"schema":installed.SCHEMA,"steps":[{"id":"generation","operation":"hub.field.v1",
                  "field":"generation","equals":1}]}
        def decode(value):
            raw = json.dumps(value).encode()
            ref = {"invocation":"fixture-plan", "sha256":sha256(raw).hexdigest(), "size":len(raw)}
            return installed.individual_recipe({"recipe":ref}, raw, {})
        self.assertNotIn("disposable_registry", decode(recipe))
        self.assertEqual(decode({**recipe, "disposable_registry":REGISTRY})["disposable_registry"], REGISTRY)
        with self.assertRaises(installed.HandoffError):
            decode({**recipe, "disposable_registry":[{**REGISTRY[0], "kind":"worker"}]})

        deployed = {"fresh_target":host.name, "publication_receipt":CASES["case-a"], "artifact_sha256":"a"*64,
                    "target_hub":state["hub"], "generation":state["generation"], "commit":"b"*40,
                    "installed_checks":{"issue":"case-a","definition":"frozen"}}
        proof = {**deployed, "deployment":"deploy-a", "verification":"verify-a", "passed":True}
        accepted = {"state":"succeeded", "role":"acceptor.flow.v1", "issue":"case-a",
                    "definition":"frozen", "report_id":"acceptor-a",
                    "exports":[{"tool":"artifact.read.v1", "result":{"content":json.dumps(proof)}}]}
        report = {"id":"acceptor-a","result":{"outcome":"mediate","detail":json.dumps({"disposable_registry":REGISTRY})}}
        native = object.__new__(NativeTargets)
        native.disposable = SimpleNamespace(pool=pool, fresh_host=lambda issue, publication, slot:
                                            pool.reserve(issue, publication, expected_slot=slot))
        native.record, native.receipt = lambda *args: report, lambda *args: deployed
        native.occurrence, native.inspect = lambda *args: accepted, lambda *args: (admin, state)
        work = {"job":"flow-deployment", "input":{"deployment":"deploy-a","acceptance":"acceptor-a"}}
        with patch("utility_enrollment.provision_disposable", return_value=enrolled) as provision:
            initial = prepare_registry(host, admin, state, REGISTRY)
            late = native.prepare_fresh_utility(work)
            self.assertEqual(late, native.prepare_fresh_utility(work))
            self.assertEqual((late["slot"], late["deployment"], late["grants"]),
                             (host.name, "deploy-a", initial["grants"]))
            self.assertEqual(provision.call_args.args, (host, admin, state))
        self.assertEqual(operations["/grants/"+late["grants"][0]],
                         {"recipient":DISPOSABLE_VALIDATOR, "job":late["job"], "tool":"registry.register.v1",
                          "input":{"kind":"tool-check", **REGISTRY[0]}, "single_use":True})
        self.assertEqual(json.loads(accepted["exports"][0]["result"]["content"]), proof)
        self.assertEqual(self.observe(b), b_install)
        self.assertFalse((b/"flow").exists())

        with closing(open_store(self.root/"flow.sqlite")) as db:
            flow = object.__new__(Flow)
            flow.db = db
            flow.delivery = SimpleNamespace(call=lambda method, path, body: {"state":"succeeded","result":late})
            db.execute("INSERT INTO issues VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       ("case-a","job","request","{}","frozen","Acceptor",2,"running","",None,0))
            db.execute("INSERT INTO steps VALUES(?,?,?,?,NULL)", ("case-a",2,"Acceptor","{}"))
            result = {"report_id":"acceptor-a","report":report["result"]}
            flow.advance_disposable_registry(dict(db.execute("SELECT * FROM issues WHERE id='case-a'").fetchone()),
                                             [{"stage":"Deploy","id":"deploy-a","observed":deployed}],
                                             result,"acceptor-occurrence",REGISTRY)
            self.assertEqual(tuple(db.execute("SELECT stage,position,parent FROM issues").fetchone()),
                             ("Acceptor",3,"acceptor-occurrence"))
            saved = json.loads(db.execute("SELECT result FROM steps").fetchone()[0])
            self.assertEqual(saved["disposable_utility_readiness"]["slot"], host.name)


    def test_flow_component_install_replay_and_wrong_serving_digest(self):
        import native_receiver as native
        import runtime_install as runtime

        def git(*args):
            return subprocess.check_output(["git", "-C", self.root, "-c", "user.name=Fixture",
                                            "-c", "user.email=fixture@example.invalid", *args], text=True).strip()

        git("init", "-q")
        source = self.root/"flow"
        source.mkdir()
        (source/"patch-maintenance.json").write_text("{}")
        executable = source/"ascin_flow.py"
        executable.write_text("VERSION = 1\n")
        git("add", "flow")
        git("commit", "-qm", "baseline")
        base = git("rev-parse", "HEAD")
        executable.write_text("VERSION = 2\n")
        git("commit", "-qam", "reviewed Flow change")
        commit = git("rev-parse", "HEAD")

        pool = self.pool()
        issue, publication = "case-a", CASES["case-a"]
        slot = pool.slot(issue, publication)
        artifact = "d"*64
        candidate = {"base":base, "commit":commit, "artifact_sha256":artifact}
        origin = {"issue":issue, "definition":"reviewed"}
        checks = {**origin, "build":publication, "batch_acceptance":{"fixture":True}}
        b = pool.reserve("case-b", CASES["case-b"])
        peer = self.start(b, "case-b")
        state = {"release":"released-core", "schema_version":1, "generation":1}
        selection = {"release_id":state["release"], "schema_version":1, "generation":1,
                     "artifact_sha256":artifact}
        work = {"id":"deploy-a", "tool":"maintenance.deploy.v1", "job":"flow-deployment", "attempt":"one",
                "input":{"publication_receipt":publication, "publication":{**candidate, "installed_checks":checks}}}
        approvals = self.root/"approvals"
        activated = []
        services = {}

        class Service:
            def __init__(self, host):
                self.host, self.unit = host, "ascin-flow-"+host.name+".service"
                self.root = host/"flow/runtime"
                self.data = services.setdefault(host, {"pid":0, "restarts":0})

            def restart(self):
                self.data["restarts"] += 1
                self.data["pid"] = self.data["restarts"]
                selected = (self.root/"current").resolve()
                manifest = runtime.verify(selected, selected.name)
                runtime.atomic_record(self.root/"health.json", {
                    "pid":self.pid(), "component":selected.name, "source":manifest["source"],
                    "hub":self.host.name, "generation":1, "route":"fixture-route",
                })

            def stop(self):
                self.data["pid"] = 0

            def stopped(self):
                return self.pid() == 0

            def pid(self):
                return self.data["pid"]

        def prepare(directory, *_args, **_kwargs):
            directory.mkdir(parents=True)
            (directory/"stage.json").write_text(json.dumps({**candidate, "publication":state["release"],
                "manifest_sha256":"manifest", "release_evidence_sha256":"release-proof", "schema_version":1,
                "schema_observation":{"schema_version":1}, "fresh_target":slot}))
            (directory/"disposable.json").write_text(json.dumps({
                "transaction_id":"core-install", "release_id":state["release"], "expected_generation":0,
                "manifest_sha256":"manifest", "release_evidence_sha256":"release-proof", "hub_id":slot,
            }))

        def activate(command, **_kwargs):
            host, request = command[3], command[-2]
            activated.append(host)
            runtime.atomic_record(host/"journal.json", {"pending":None, "selected":selection,
                "transactions":{"core-install":{"phase":"confirmed", "target":selection,
                                                "approval_sha256":sha256(request.read_bytes()).hexdigest()}}})

        def receiver():
            policy = SimpleNamespace(pool=self.pool(), policy={"hub_id":"template"}, package=prepare,
                                     transfer_staged=lambda *_:None, installed_reads={},
                                     fresh_host=lambda issue, publication, slot=None:
                                         self.pool().reserve(issue, publication, expected_slot=slot))
            targets = NativeTargets(None, {"disposable":self.template, "production":self.prod}, approvals, policy)
            targets.occurrence = lambda _: origin
            targets.approved_checks = lambda *_: False
            targets.packaged_checks = lambda *_: {"steps":[]}
            targets.inspect = lambda host, _: (None, {**state, "hub":host.name})
            return targets

        with patch.object(native, "reviewed_candidate", return_value=({}, candidate)), patch.object(
                native, "subprocess", SimpleNamespace(run=activate)), patch("slot_runtime.SlotService", Service), patch.object(
                runtime.Installer, "reconcile_enrollment", return_value={"fixture":True}):
            first = receiver().run(work)
            host = pool.reserve(issue, publication, expected_slot=first["fresh_target"])
            evidence = first["flow_runtime"]
            self.assertEqual((first["fresh_target"], evidence["reviewed"]["source"]), (slot, commit))
            self.assertEqual(evidence["reviewed"]["sha256"], evidence["serving"]["component"])
            self.assertTrue(installed.flow_runtime_matches(first))
            self.assertEqual((host/"flow/runtime/current/ascin_flow.py").read_text(), "VERSION = 2\n")
            self.assertEqual(read(host/"flow/runtime/enrollment.json")["core"],
                             "http://127.0.0.1:"+str(read(host/"host.json")["port"]))
            Service(host).restart()
            restarted = receiver()
            self.assertEqual(restarted.run(work), first)
            self.assertEqual(activated, [host])
            self.assertEqual(services[host]["restarts"], 2)

            health = host/"flow/runtime/health.json"
            runtime.atomic_record(health, {**read(health), "component":"f"*64})
            restarted.receipt = lambda *_: first
            verify = {"id":"verify-a", "tool":"maintenance.observe.v1", "job":"flow-deployment", "attempt":"two",
                      "input":{"deployment_receipt":"deploy-a"}}
            with self.assertRaisesRegex(ValueError, "serving Flow component differs"):
                restarted.run(verify)
            with self.assertRaises(disposable.CapacityUnavailable):
                pool.reserve("case-c", CASES["case-c"])
            self.assertEqual(self.observe(b), peer)
            pool.release(issue, publication)
            self.assertTrue(Service(host).stopped())
            self.assertFalse((host/"flow").exists())
            self.assertEqual(self.observe(b), peer)

    def test_cancelled_case_settles_remote_attempt_before_reset_and_replay(self):
        pool = self.pool()
        host = pool.reserve("case-a", CASES["case-a"])
        peer = pool.reserve("case-b", CASES["case-b"])
        peer_proof = self.start(peer, "case-b")
        work = {"id":"revised-deploy", "tool":"maintenance.deploy.v1", "attempt":"original",
                "input":{"publication_receipt":"revised-publication"}}
        state = {"remote":"remote-running", "runs":0}
        def core_call(method, path):
            if path == "/invocations/case-a":
                return {"job":{"id":"case-a-job"}}
            if path == "/invocations/case-b":
                return {"job":{"id":"case-b-job"}}
            if path.endswith("/cancel"):
                return {"cancelled":path == "/jobs/case-a-job/cancel"}
            if path == "/resolve/invocations?job=flow-deployment&after=0":
                return [{"cursor":1,"id":work["id"],"tool":work["tool"],"state":state["remote"]}]
            if path == "/resolve/invocations?job=flow-deployment&after=1":
                return []
            if path == "/invocations/" + work["id"]:
                return work
            raise AssertionError(path)
        targets = NativeTargets(SimpleNamespace(call=core_call), {}, self.root/"approvals",
                                SimpleNamespace(pool=pool))
        targets.deployment_case = lambda _: "case-a"
        def forbidden_run(*args):
            state["runs"] += 1
            raise AssertionError("cancelled delivery must never allocate or install")
        targets.run = forbidden_run
        def delivery(method, path, body=None):
            if method == "POST":
                return work
            self.assertEqual(path, "/outcomes/" + work["id"])
            self.assertIn("cancelled", body["outcome"]["error"])
            state["remote"] = "failed"
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE deliveries(id TEXT PRIMARY KEY,attempt TEXT,outcome TEXT)")
            targets.reclaim_cancelled()
            self.assertTrue(host.exists())
            cycle(db, SimpleNamespace(call=delivery), targets)
            self.assertTrue(host.exists())
            # Unknown activation must retain its reservation even after settlement.
            (host/"journal.json").write_text(json.dumps({"pending":"unknown", "selected":None}))
            targets.reclaim_cancelled()
            self.assertTrue(host.exists())
            (host/"journal.json").write_text(json.dumps({"pending":None, "selected":None}))
            targets.reclaim_cancelled()
            self.assertFalse(host.exists())
            cycle(db, SimpleNamespace(call=delivery), targets)
            targets.reclaim_cancelled()
            self.assertEqual(state["runs"], 0)
            self.assertTrue(read(pool.release_record(host.name))["released"])
            self.assertEqual(self.observe(peer), peer_proof)

    def test_uncertain_activation_mediates_without_reset_and_preserves_binding(self):
        from native_receiver import ReconciliationRequired
        pool = self.pool()
        host = pool.reserve("case-a", CASES["case-a"])
        (host/"journal.json").write_text(json.dumps({"pending":"unknown", "selected":None}))
        failure = {"id":"failed-deploy", "deployment_failure":{"reservation":{
            "issue":"case-a", "publication":CASES["case-a"], "slot":host.name,
            "definition":"pinned", "artifact_sha256":"a"*64}}}
        binding = failure["deployment_failure"]["reservation"]
        with self.assertRaises(ReconciliationRequired):
            pool.release("case-a", CASES["case-a"], reconciled=lambda target:
                         NativeTargets.confirm_failed_target_reconciled(target, {"after":{"selected":None}}))
        self.assertTrue(host.exists())
        self.assertFalse(pool.release_record(host.name).exists())
        report = {"report_id":"inspected-deployer", "exports":[{
            "tool":"receipt.inspect.v1", "result":failure}],
            "report":{"outcome":"failed", "detail":"Rework after release failure"}}
        with closing(open_store(self.root/"uncertain-flow.sqlite")) as db:
            db.execute("INSERT INTO issues VALUES(?,?,?,?,?,?,?,?,?,?,?)", (
                "case-a","job","request",json.dumps({"mediate":"Mediator"}),"pinned","Deployer",2,
                "running","","previous-occurrence",0))
            db.execute("INSERT INTO steps VALUES(?,?,?,?,NULL)", ("case-a",2,"Deployer","{}"))
            flow = object.__new__(Flow)
            flow.db = db
            # Ordinary reset execution remains pending without advancing or losing evidence.
            flow.delivery = SimpleNamespace(call=lambda *_: {"state":"remote-running"})
            issue = dict(db.execute("SELECT * FROM issues").fetchone())
            self.assertFalse(flow.reset_failed_disposable(issue, failure, binding, report))
            self.assertEqual(db.execute("SELECT stage FROM issues").fetchone()[0], "Deployer")
            flow.delivery = SimpleNamespace(call=lambda *_: {
                "state":"failed", "detail":"the failed Core activation still requires reconciliation"})
            self.assertFalse(flow.reset_failed_disposable(issue, failure, binding, report))
            current = dict(db.execute("SELECT * FROM issues").fetchone())
            self.assertEqual((current["stage"], current["state"], current["position"]),
                             ("Mediator", "running", 3))
            handoff = json.loads(db.execute("SELECT result FROM steps").fetchone()[0])
            self.assertEqual(handoff["mediation_resume"], "Deployer")
            self.assertEqual(handoff["report"]["outcome"], "mediate")
            self.assertEqual(handoff["disposable_recovery"]["reservation"], binding)
            self.assertEqual(handoff["disposable_recovery"]["failure"], failure["id"])
            self.assertEqual(handoff["disposable_recovery"]["reconciliation"], report["report_id"])
            self.assertIn("reset-disposable-", handoff["disposable_recovery"]["reset"])
            self.assertEqual(report["report"]["outcome"], "failed")
            self.assertTrue(host.exists())

    def test_terminal_failure_dispatch_waits_for_reconciliation_and_reuses_slot(self):
        pool = self.pool()
        a = pool.reserve("case-a", CASES["case-a"])
        b = pool.reserve("case-b", CASES["case-b"])
        prior = self.start(a, "case-a")
        peer = self.start(b, "case-b")
        proof = self.root/"retained-deployment-proof.json"
        proof.write_text(json.dumps(prior))
        journal = a/"journal.json"
        journal.write_text(json.dumps({"pending":None}))
        binding = {"issue":"case-a", "definition":"reviewed", "publication":CASES["case-a"],
                   "slot":a.name, "artifact_sha256":prior["artifact_sha256"]}
        failure = {"id":"deploy-a", "tool":"maintenance.deploy.v1", "state":"failed",
                   "caller":"participant:flow-native-delivery", "job":{"id":"flow-deployment"},
                   "deployment_failure":{"reservation":binding, "after":{"pending":True}}}
        result = {"report_id":"deployer-a","report":{"outcome":"failed","detail":"Return to Coder after inspected release failure."},
                  "exports":[{"tool":"receipt.inspect.v1","result":failure}]}
        report = {"id":result["report_id"], "job":{"id":"work-deployer-occurrence"},
                  "tool":"case.report.v1", "state":"succeeded", "result":result["report"]}
        occurrence = {**binding, "id":"deployer-occurrence", "state":"succeeded", "role":"deployer.flow.v1",
                      "report_id":report["id"], "exports":result["exports"]}
        records = {"/invocations/deploy-a":failure, "/invocations/deployer-a":report,
                   "/occurrences/deployer-occurrence":occurrence, "/assignments/deployer-occurrence":{
                       "instructions":json.dumps({"deployment_recovery":{"receipt":"deploy-a"}})}}
        core = SimpleNamespace(call=lambda _, path: records[path])
        waiting = {"id":"case-c-deploy", "tool":"maintenance.deploy.v1","attempt":"original"}
        settled, reset_work = {}, {}

        def send_reset(_, path, body):
            reset_work.update(id=path.split("/")[-1], attempt="reset-original", **body)
            return {"state":"succeeded","result":settled[reset_work["id"]]["outcome"]} if (
                reset_work["id"] in settled) else {"state":"remote-queued"}

        def delivery(method, path, body=None):
            if method == "PUT":
                settled[path.split("/")[-1]] = body
                return None
            if path == "/claim":
                return waiting
            if path == "/claim?after=case-c-deploy" and reset_work["id"] not in settled:
                return reset_work
            return None

        flow = object.__new__(Flow)
        flow.delivery = SimpleNamespace(call=send_reset)

        def receiver():
            return NativeTargets(core, {}, self.root/"approvals", SimpleNamespace(pool=self.pool()))

        with closing(sqlite3.connect(":memory:")) as db, patch("native_receiver.reviewed_candidate",
                return_value=({}, {"artifact_sha256":binding["artifact_sha256"]})):
            db.execute("CREATE TABLE deliveries(id TEXT PRIMARY KEY,attempt TEXT,outcome TEXT)")
            self.assertFalse(flow.reset_failed_disposable({"id":"case-a"}, failure, binding, result))
            native = receiver()
            run = native.run

            def dispatch(work, recovery=None):
                if work == waiting:
                    return {"slot":pool.reserve("case-c", CASES["case-c"]).name}
                return run(work, recovery)

            native.run = dispatch
            native.cancellation_requested = lambda _: False
            connector = SimpleNamespace(call=delivery)
            after = cycle(db, connector, native)
            self.assertEqual(after, waiting["id"])
            self.assertEqual(self.observe(a), prior)
            a_unit = read(a/"host.json")["unit"]
            self.keep_serving.add(a_unit)
            self.assertEqual(cycle(db, connector, native, after), reset_work["id"])
            self.assertEqual(settled, {})
            self.keep_serving.remove(a_unit)

            # A restarted receiver finishes the same reset and replays its outcome.
            self.assertEqual(receiver().run(reset_work)["baseline"], "empty")
            self.assertEqual(cycle(db, connector, native, after), waiting["id"])
            self.assertTrue(flow.reset_failed_disposable({"id":"case-a"}, failure, binding, result))
            self.assertEqual(result["disposable_reset"]["failure"], "deploy-a")
            self.assertEqual(result["disposable_reset"]["artifact_sha256"], prior["artifact_sha256"])
            cycle(db, connector, native)
            self.assertEqual(settled[waiting["id"]]["attempt"], waiting["attempt"])
            c = pool.reserve("case-c", CASES["case-c"])
            self.assertEqual(list((c/"datasets").iterdir()), [])
            self.assertEqual(self.observe(b), peer)
            self.assertEqual(read(proof), prior)
            self.assertFalse(a.exists())


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]], verbosity=2)
