"""Drive guarded routing and handoff overflow through isolated Core and Flow."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

from git_pin import HUB, PROJECT

sys.path.insert(0, str(PROJECT / "flow"))
from ascin_flow import Client, Flow, encode, open_store
from enroll import enroll
from route_overrides import read


class DropDispatchReply(Client):
    def __init__(self, url, token):
        super().__init__(url, token)
        self.lost = None

    def call(self, method, path, body=None):
        receipt = super().call(method, path, body)
        if method == "PUT" and path.startswith("/occurrences/"):
            context = body.get("individual_context", json.loads(body["instructions"]))
            if self.lost is None and context.get("route_work"):
                self.lost = receipt["id"]
                raise ConnectionError("lost occurrence admission reply")
        return receipt


def rejected(status, call):
    try:
        call()
    except HTTPError as error:
        assert error.code == status, error.read()
    else:
        raise AssertionError(f"expected HTTP {status}")


def rehearse(root):
    source = root / "source"
    subprocess.run(["git", "init", "-qb", "main", source], check=True)
    (source / "counter.py").write_text("def count():\n    return 1\n")
    subprocess.run(["git", "-C", source, "add", "counter.py"], check=True)
    subprocess.run(["git", "-C", source, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                    "-c", "commit.gpgsign=false", "commit", "-qm", "Fixture"], check=True)

    token = secrets.token_hex(32)
    env = {**os.environ, "ASCIN_PORT": "0", "ASCIN_TOKEN": token,
           "ASCIN_CODEX_BIN": str(PROJECT / "tests/flow_provider.py"),
           "ASCIN_CODEX_HEADLESS_WORKERS": "1"}
    with subprocess.Popen([HUB, source, root / "core"], stdout=subprocess.PIPE, text=True, env=env) as core:
        try:
            verify_cases(root, core.stdout.readline().strip(), token)
        finally:
            core.terminate()
            core.wait(timeout=10)


def verify_cases(root, url, token):
    admin = Client(url, token)
    definition = json.loads((PROJECT / "flow/patch-maintenance.json").read_text())
    stages = ("Scoper", "Tester", "Coder", "Reviewer", "Mediator")
    steps = {stage: definition["steps"][stage] for stage in stages}
    steps["Tester"].pop("requires")
    steps["Reviewer"].pop("passed")
    route = {key: definition[key] for key in ("first", "mediate", "mediate_blocked", "route_overrides")}
    route.update(steps=steps, mediation_routes={"Reviewer": {"Tester": [], "Coder": []}})
    keys = root / "keys"
    enroll(url, keys, route, admin=admin)

    owner_token = secrets.token_hex(32)
    admin.call("PUT", "/participants/route-owner", {"receiver": "flow", "role": "monitor.v1",
                 "token_sha256": hashlib.sha256(owner_token.encode()).hexdigest()})
    owner = Client(url, owner_token)
    owner.call("PUT", "/jobs/route-fixture", {"job_type": "ascin.monitor.v1", "receiver": "flow"})
    security = Client(url, (keys / "flow-security-admin").read_text())
    security.call("PUT", "/grants/route-start", {"recipient": "route-owner", "job": "route-fixture",
                  "tool": "flow.start.v1"})
    flow_token = (keys / "flow-route").read_text()
    dispatcher = DropDispatchReply(url, flow_token)
    receiver = Client(url + "/receivers/flow", (keys / "flow-receiver").read_text())
    state = root / "flow.sqlite"

    def start(case, description):
        owner.call("PUT", "/invocations/" + case, {"job": "route-fixture", "tool": "flow.start.v1",
                   "input": {"request": "Rehearse queued routing " + description}})

    def drive(db, client, case, goal):
        flow = Flow(db, client, receiver, route, client)
        flow.health()
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            flow.receive()
            flow.tick()
            row = db.execute("SELECT * FROM issues WHERE id=?", (case,)).fetchone()
            if row and goal(row):
                return row
            assert not row or row["state"] != "blocked", dict(row)
            time.sleep(.12)
        raise AssertionError(dict(row) if row else case)

    start("route-first", "within the case's authority.")
    with closing(open_store(state)) as db:
        rejected_route = read(db, "route-first")
        assert not rejected_route["active"]
        try:
            drive(db, dispatcher, "route-first", lambda row: row["state"] == "accepted")
        except ConnectionError as error:
            assert str(error) == "lost occurrence admission reply" and dispatcher.lost
        else:
            raise AssertionError("the dispatch reply was delivered")
        active = read(db, "route-first")["active"]
        assert active["steps"][0]["state"] == "pending", active
        assert admin.call("GET", "/occurrences/" + dispatcher.lost)["id"] == dispatcher.lost

    with closing(open_store(state)) as db:
        client = Client(url, flow_token)
        drive(db, client, "route-first", lambda row: row["state"] == "accepted")
        rows = db.execute("SELECT stage,input,result FROM steps WHERE issue=? ORDER BY position", ("route-first",)).fetchall()
        assert [row["stage"] for row in rows] == ["Scoper", "Tester", "Coder", "Reviewer", "Mediator",
                                                 "Tester", "Coder", "Reviewer"]
        receipts = [json.loads(row["result"]) for row in rows]
        assert receipts[5]["id"] == dispatcher.lost
        assert len({r["id"] for r in receipts}) == len(receipts)
        for position in (0, 1, 2, 3, 7):
            assignment = admin.call("GET", "/assignments/" + receipts[position]["id"])
            assert all(tool["id"] != "case.route.v1" for tool in assignment["settings"]["tools"])
        for position in (4, 5, 6):
            assignment = admin.call("GET", "/assignments/" + receipts[position]["id"])
            assert any(tool["id"] == "case.route.v1" for tool in assignment["settings"]["tools"])
        compacted = [json.loads(row["input"]) for row in rows]
        assert all(len(body["instructions"].encode()) <= 1024 for body in compacted)
        for body in compacted:
            assert set(json.loads(body["instructions"])) == {"job","task","context"}
            assert "individual_context" in body and "handoff_overflow" not in body
        assert compacted[5]["individual_context"]["route_work"]
        snapshot = read(db, "route-first")
        assert snapshot["active"] is None and snapshot["history"][-1]["resolution"] == "completed"
        assert [entry["state"] for entry in snapshot["history"][-1]["proposal"]["steps"]] == ["settled", "settled"]

        route_job = admin.call("GET", "/assignments/" + receipts[4]["id"])["job"]
        rejected(403, lambda: admin.call("PUT", "/invocations/outside-assignment",
                 {"job": route_job, "tool": "case.route.v1", "input": {}}))

        for choice in ("approve", "cancel"):
            case = "route-" + choice
            start(case, "with owner approval.")
            row = drive(db, client, case, lambda row: row["state"] == "waiting")
            result = json.loads(db.execute("SELECT result FROM steps WHERE issue=? AND position=?",
                                          (case, row["position"])).fetchone()[0])
            gate = result["scope_change_gate"]
            path = "/occurrences/" + gate["binding"]["gate"] + "/continue"
            assert read(db, case)["active"] is None
            answer = encode({**gate["binding"], "choice": choice})
            rejected(403, lambda: client.call("PUT", path, answer))
            owner.call("PUT", path, answer)
            owner.call("PUT", path, answer)
            final = "accepted" if choice == "approve" else "cancelled"
            drive(db, client, case, lambda row: row["state"] == final)
            assert read(db, case)["active"] is None
            count = db.execute("SELECT count(*) FROM steps WHERE issue=?", (case,)).fetchone()[0]
            assert count == (8 if choice == "approve" else 5), (choice, count)
    print("Queued routing passed guarded dispatch, pinned context reads, lost-reply recovery, and owner approval and cancellation.")


if __name__ == "__main__":
    scratch = PROJECT / ".ascin/scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="queued-route-", dir=scratch) as directory:
        rehearse(Path(directory))
