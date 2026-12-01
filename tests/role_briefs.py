"""Check case-open brief selection against the running Flow test hub."""
from contextlib import closing
import json
import sqlite3
import time
from urllib.error import HTTPError

from ascin_flow import Flow, open_store
from native_release import invoke


def check_new_case(root, route, admin, owner, dispatcher, receiver):
    with closing(sqlite3.connect(root/"core/coordination.sqlite")) as core:
        base = json.loads(core.execute(
            "SELECT definition FROM scoped_roles WHERE role='reviewer.flow.v2'").fetchone()[0])
    for number, changes in (
        (10, {"handoff": "Attach the second case's verification.", "actions": list(reversed(base["actions"]))}),
        (11, {"profile": "luna-6-high.v1"}),
        (12, {"actions": [*base["actions"], "scratch.read.v1"]}),
    ):
        invoke(admin, f"brief-revision-{number}", "flow-registration", "registry.register.v1", {
            "kind": "scoped-role", "id": f"reviewer.flow.v{number}", "definition": {**base, **changes}})
    assert owner.call("GET", "/resolve/role-briefs") == {}
    assert dispatcher.call("GET", "/resolve/role-briefs")["flow-reviewer"] == {
        "role": "reviewer.flow.v1", "brief_revision": "reviewer.flow.v10"}
    with closing(open_store(root/"new-case.sqlite")) as db:
        definition = json.loads(route.read_text())
        definition["steps"]["Coder"]["brief_revision"] = "coder.flow.v1"
        flow = Flow(db, dispatcher, receiver, definition, None)
        ident = "brief-after-registration"
        request = {"job": "feature", "tool": "flow.start.v1", "input": {"request": "Check the updated brief."}}
        owner.call("PUT", "/invocations/"+ident, request)
        deadline = time.monotonic()+10
        while time.monotonic() < deadline:
            flow.receive()
            receipt = owner.call("GET", "/invocations/"+ident)
            if receipt["state"] == "succeeded":
                break
            time.sleep(.05)
        assert receipt["state"] == "succeeded", receipt
        issue = db.execute("SELECT * FROM issues WHERE id=?", (ident,)).fetchone()
        pins = flow.describe(issue)["role_briefs"]
        assert pins["Reviewer"] == "reviewer.flow.v10" and pins["Coder"] == "coder.flow.v1"
        for bad in ("scoper.flow.v2", "reviewer.flow.v11", "reviewer.flow.v12", "latest"):
            try:
                dispatcher.call("PUT", "/occurrences/invalid-brief", {
                    "issue": ident, "definition": issue["digest"], "worker": "flow-reviewer",
                    "role": "reviewer.flow.v1", "instructions": "Review the case.", "brief_revision": bad})
            except HTTPError as error:
                assert error.code == 403, error.read()
            else:
                raise AssertionError(f"unauthorized brief admitted: {bad}")
        admin.call("DELETE", "/dispatch-grants/flow-route/flow-reviewer")
        try:
            assert "flow-reviewer" not in dispatcher.call("GET", "/resolve/role-briefs")
            assert "error" in flow.start_issue({"id": "no-review", "job": "feature", "input": request["input"]})
            assert db.execute("SELECT 1 FROM issues WHERE id='no-review'").fetchone() is None
        finally:
            admin.call("PUT", "/dispatch-grants/flow-route/flow-reviewer")
    with closing(sqlite3.connect(root/"core/coordination.sqlite")) as core:
        assert not core.execute("SELECT 1 FROM jobs WHERE id='work-invalid-brief'").fetchone()
