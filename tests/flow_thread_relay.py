"""Exercise Flow and the native Codex relay with Core and app-server protocol fixtures."""
import copy
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "flow"))
from ascin_flow import Flow, encode, open_store
import enroll
import originating_thread as thread
from thread_relay import AppError, CodexApp, ThreadRelay, open_posts

sys.path.insert(0, str(ROOT / "src"))
from migration_snapshot import _CATEGORIES, verification_patch, verify_continuity


class AppServer:
    def __init__(self):
        self.thread = "original-thread"
        self.email = "owner@example.invalid"
        self.turns = []

    @contextmanager
    def connect(self):
        yield self

    def call(self, method, **params):
        if method == "account/read":
            assert params == {"refreshToken": False}
            return {"account": {"type": "chatgpt", "email": self.email}}
        assert params["threadId"] == self.thread
        if method == "thread/read":
            turns = self.turns if params["includeTurns"] else []
            return {"thread": {"id": self.thread, "status": {"type": "idle"}, "turns": turns}}
        if method == "thread/resume":
            return {"thread": {"id": self.thread, "status": {"type": "idle"}}}
        assert method == "turn/start", (method, params)
        assert params["approvalPolicy"] == "never" and params["sandboxPolicy"] == {"type": "readOnly"}
        turn = {"id": "turn-" + str(len(self.turns) + 1), "items": [
            {"type": "userMessage", "id": "item-" + str(len(self.turns) + 1),
             "content": copy.deepcopy(params["input"])}]}
        self.turns.append(turn)
        return {"turn": {"id": turn["id"]}}


def rejects(action):
    try:
        action()
    except (AppError, ValueError):
        return
    raise AssertionError("expected the relay to reject this request")


class Receiver:
    def __init__(self):
        self.work = None
        self.report = None

    def call(self, method, path, body=None):
        if (method, path) == ("POST", "/claim"):
            return copy.deepcopy(self.work)
        assert (method, path) == ("PUT", "/outcomes/" + self.work["id"])
        assert body["attempt"] == self.work["attempt"]
        self.report = body["outcome"]


class Core:
    def __init__(self, gate):
        self.gate = gate
        self.packets = {}
        self.occurrences = {}

    def call(self, method, path, body=None):
        if method == "PUT" and path.startswith(f"/jobs/{thread.JOB}/messages/"):
            assert path not in self.packets, "waiting again republished the packet"
            self.packets[path] = body
            return
        if method == "GET" and path == "/occurrences/" + self.gate["id"]:
            return copy.deepcopy(self.gate)
        assert method == "PUT" and path.startswith("/occurrences/"), (method, path)
        if body["parent"] is None:
            self.gate["id"] = path.rsplit("/", 1)[-1]
            return copy.deepcopy(self.gate)
        assert self.gate["continuation"], "Flow bypassed Core continuation"
        assert self.occurrences.setdefault(path, body) == body
        return {"state":"queued"}


def exercise(temp):
    private, public = temp / "private.pem", temp / "public.pem"
    subprocess.run(["openssl", "genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256",
                    "-out", str(private)], check=True)
    subprocess.run(["openssl", "pkey", "-in", str(private), "-pubout", "-out", str(public)], check=True)
    server = AppServer()
    app = CodexApp(server.connect, server.email, server.thread)
    # Queue fixture confirms the notice in history immediately.
    def queue(text):
        item = app.post(text)
        return {"follow_up": "queue-" + item, "delivery": "queued"}
    app.queue = queue
    app.queued_post = lambda text: None
    post_db = temp / "relay.sqlite"

    def setup_relay():
        return ThreadRelay(app, "fixture-app", "core-owner", public, open_posts(post_db), "https://core.example.invalid")

    relay = setup_relay()
    new_enrollment = lambda issue: relay.enroll(server.thread, "owner-job", issue, private)
    rejects(lambda: relay.enroll("different-thread", "owner-job", "wrong", private))
    server.email = "other@example.invalid"
    rejects(lambda: new_enrollment("wrong-account"))
    server.email = "owner@example.invalid"
    enrollment = new_enrollment("opted-in")
    question = "Include the import adapter?\nUse the exact name: Ångström."
    decisions = [{"type":"string", "non_blank":True, "max_bytes":4096}]
    evidence = {"id":"fixture-evidence", "tool":"source.read.v1", "result":{"commit":"saved-pin"}}
    gate = {"id":None, "state":"succeeded", "awaiting_owner":True, "continuation":None,
            "scope_gate":{"role":"scoper.flow.v1", "question":question, "decisions":decisions},
            "report":{"outcome":"clarification", "detail":question}, "exports":[evidence]}
    definition = {"first":"Scoper", "steps":{"Scoper":{"role":"scoper.flow.v1", "worker":"flow-scoper",
                  "instruction":"Ask only the scope question.", "passed":None}}}
    core, receiver = Core(gate), Receiver()
    with open_store(temp / "flow.sqlite") as db:
        flow = Flow(db, core, receiver, definition, core, thread_delivery=core, thread_public_key=public)

        def start(issue, binding, *, owner="core-owner", caller="participant:core-owner"):
            receiver.work = {"id":issue, "job":"owner-job", "attempt":"first", "tool":"flow.start.v1",
                             "origin":{"owner":owner, "caller":caller}, "input":{"request":"Scope the import."}}
            if binding is not None:
                receiver.work["input"]["originating_thread"] = binding
            flow.receive()
            return receiver.report

        start("legacy", None)
        with db:
            db.execute("UPDATE issues SET state='accepted' WHERE id='legacy'")
        assert not db.execute("SELECT * FROM originating_threads").fetchall()
        assert "error" in start("copied", enrollment)
        assert "error" in start("modified", new_enrollment("modified") | {"thread":"other-thread"})
        assert "error" in start("other-owner", new_enrollment("other-owner"),
                                owner="other-owner", caller="participant:other-owner")
        assert "error" in start("other-caller", new_enrollment("other-caller"), caller="operator")
        assert start("opted-in", enrollment)["issue"] == "opted-in"
        flow.receive()
        assert db.execute("SELECT count(*) FROM originating_threads").fetchone()[0] == 1
        for _ in range(4):
            flow.tick()
        waiting = db.execute("SELECT * FROM issues WHERE id='opted-in'").fetchone()
        assert waiting["state"] == "waiting" and waiting["position"] == 1
        [packet] = list(core.packets.values())
        assert packet["topic"] == thread.TOPIC
        notice = packet["body"]
        assert notice["enrollment"] == enrollment and notice["gate"] == gate["id"]
        assert notice["question"] == question and notice["decisions"] == decisions
        assert notice["role"] == "scoper.flow.v1" and notice["issue"] == "opted-in"
        assert flow.describe(waiting)["owner_scope_notices"] == [{"gate":gate["id"], "packet":notice["notice"]}]

        relay_rx = Receiver()
        relay_rx.work = {"id":"callback", "job":thread.JOB, "attempt":"first", "tool":thread.TOOL, "input":notice}
        relay.receive(relay_rx)
        relay.posts.close()
        relay = setup_relay()
        relay.receive(relay_rx)
        assert relay_rx.report["notice"] == notice["notice"]
        assert relay_rx.report["thread"] == server.thread
        assert relay_rx.report["follow_up"] == "item-1"
        assert relay_rx.report["queue_id"] == "queue-item-1"
        assert relay_rx.report["delivery"] == "confirmed"
        [turn] = server.turns
        [item] = turn["items"]
        text = item["content"][0]["text"]
        assert text.endswith("\n\n" + question)
        assert f"Gate: {gate['id']}\n" in text
        assert f"Owner continuation: PUT https://core.example.invalid/occurrences/{gate['id']}/continue\n" in text
        assert "Case: opted-in\n" in text and "Role: scoper.flow.v1\n" in text
        assert f"Available decision: {encode(decisions)}\n" in text
        rejects(lambda: relay.post(notice | {"question":"changed"}))
        rejects(lambda: relay.post(notice | {"enrollment":enrollment | {"thread":"different-thread"}}))
        assert len(server.turns) == 1
        relay.posts.close()
        assert len(core.occurrences) == 0
        gate.update(awaiting_owner=False, continuation="Include it.")
        gate.pop("scope_gate")
        for _ in range(3):
            flow.tick()
        resumed = db.execute("SELECT * FROM issues WHERE id='opted-in'").fetchone()
        assert resumed["state"] == "running" and resumed["position"] == waiting["position"]
        assert resumed["digest"] == waiting["digest"] and resumed["id"] == waiting["id"]
        [handoff] = core.occurrences.values()
        assert handoff["evidence"] == [evidence["id"]] and handoff["parent"] == gate["id"]
        assert handoff["issue"] == waiting["id"] and handoff["definition"] == waiting["digest"]
        assert flow.case_decisions("opted-in") == [{"parent":gate["id"], "decision":"Include it."}]

        gate_free = new_enrollment("gate-free")
        assert start("gate-free", gate_free)["issue"] == "gate-free"
        assert flow.case_decisions("gate-free") == []
        history = [{"stage":"Deploy", "report":{"outcome":"passed"},
                    "observed":{"artifact_sha256":"a"*64, "target_hub":"disposable-hub"}}]
        next_action = "Review disposable acceptance."
        for issue, report in (("legacy", "legacy-pass"), ("gate-free", "acceptance-pass"),
                              ("gate-free", "acceptance-replay")):
            with db:
                flow.queue_acceptance_notice(issue, {"report_id":report}, history, next_action)
            flow.publish_owner_notice()
        [acceptance] = [packet["body"] for packet in core.packets.values()
                        if packet["topic"] == thread.ACCEPTANCE_TOPIC]
        assert acceptance == {"issue":"gate-free", "enrollment":gate_free,
                              "notice":thread.acceptance_packet_id("gate-free", "acceptance-pass"),
                              "report":"acceptance-pass", "outcome":"passed", "target":"disposable-hub",
                              "artifact":"a"*64, "next_action":next_action}


def check_upgrade():
    legacy = {"type":"object", "properties":{"request":{"type":"string"}},
              "required":["request"], "additionalProperties":False}
    definition = {"id":"flow.start.v1", "protocol":"receiver-json.v1", "input_schema":legacy}
    with sqlite3.connect(":memory:") as db:
        db.executescript("CREATE TABLE tools(id TEXT, definition TEXT);"
                         "CREATE TABLE receiver_operations(receiver TEXT, tool TEXT);"
                         "INSERT INTO receiver_operations VALUES('flow','flow.start.v1');")
        db.execute("INSERT INTO tools VALUES(?,?)", (definition["id"], encode(definition)))
        db.executescript((ROOT / "src/originating_thread.sql").read_text())
        expected = enroll.object_schema({
            "request":{"type":"string"},
            "originating_thread":enroll.object_schema({key:{"type":"string"} for key in thread.ENROLLMENT_FIELDS}),
        }, ["request"])
        [migrated] = db.execute("SELECT definition FROM tools").fetchone()
        assert migrated == encode(definition | {"input_schema":expected})
        assert db.execute("PRAGMA user_version").fetchone() == (34,)
        records = {category:[] for category, *_ in _CATEGORIES}
        records["tools"] = [{"id":definition["id"], "definition":encode(definition)}]
        records["receiver_operations"] = [{"receiver":"flow", "tool":definition["id"]}]
        before = {"schema_version":33, "records":records, "repository_pins":[],
                  "retained_git_commits":[], "artifact_sha256s":[]}
        after = copy.deepcopy(before)
        after["schema_version"] = 34
        after["records"]["tools"][0]["definition"] = migrated
        verify_continuity(before, after)
        base = {"release_id":"serving", "schema_version":33, "manifest_sha256":"a"*64}
        target = {"artifact_sha256":"b"*64, "schema_version":34}
        patch = {"version":1, "base":base | {"generation":8}, "target":target, "tool_inputs":{
            definition["id"]: {"before":definition["input_schema"],
                               "add_optional":{"originating_thread":expected["properties"]["originating_thread"]}}}}
        manifest = target | {"migration_patch":patch}
        verified = verification_patch(manifest, base, 8)
        verify_continuity(before, after, verified)
        for stale, generation in ((manifest, 9), (manifest | {"artifact_sha256":"c"*64}, 8)):
            try:
                verification_patch(stale, base, generation)
            except ValueError as error:
                assert "serving generation or target artifact" in str(error)
            else:
                raise AssertionError("accepted a stale migration patch")
        after["records"]["tools"][0]["definition"] = migrated.replace("receiver-json.v1", "unexpected")
        try:
            verify_continuity(before, after, verified)
        except ValueError as error:
            assert "changed historical record in tools" in str(error)
        else:
            raise AssertionError("migration continuity allowed an unrelated tool change")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temporary:
        exercise(Path(temporary))
    check_upgrade()
    print("PASS: signed owner enrollment, exact once-per-gate Codex RPC transcript, one gated resume, and schema upgrade (protocol fixtures)")
