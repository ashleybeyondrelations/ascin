"""Drive managed job.open.v1 through Core, including a scripted assignment."""
from contextlib import closing
import hashlib
import json
import os
import secrets
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.request import Request, urlopen

from git_pin import hub
from provisioning import reject
from tool_revisions import wait

ROLE = "maintainer.v2"
RECEIVER = "ascin.coordination"
JOB_TYPE = "ascin.development.v1"
SOURCE_SET = "ascin.build-sources.v3"
OPEN = {"receiver": RECEIVER, "job_type": JOB_TYPE}
TOOL = "job.open.v1"


def participant(admin, name):
    token = secrets.token_hex(32)
    admin("/participants/" + name, {"role": ROLE, "receiver": RECEIVER,
                                    "token_sha256": hashlib.sha256(token.encode()).hexdigest()})

    def api(path, body=None):
        request = Request(admin.url + path, method="GET" if body is None else "PUT",
                          headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                          data=None if body is None else json.dumps(body).encode())
        with urlopen(request, timeout=20) as response:
            return json.load(response)
    return api


def invoke(api, ident, tool, job, inputs, failure=None):
    api("/invocations/" + ident, {"job": job, "tool": tool, "input": inputs})
    receipt = wait(api, ident)
    if failure is None:
        assert receipt["state"] == "succeeded", receipt
    else:
        assert receipt["state"] == "failed" and failure in receipt["detail"], receipt
    return receipt


def job_records(state):
    with closing(sqlite3.connect(state / "coordination.sqlite")) as db:
        return [db.execute(f"SELECT * FROM {table} ORDER BY 1,2").fetchall()
                for table in ("jobs", "job_source_commits", "job_start_here", "assignment_context",
                              "job_shared_sources", "shared_git_pins")]


def exercise(root):
    repo, state = root / "repo", root / "state"
    repo.mkdir()

    def git(*args):
        return subprocess.check_output(["git", "-C", repo, "-c", "user.name=Fixture",
                                        "-c", "user.email=fixture@example.invalid",
                                        "-c", "commit.gpgsign=false", *args], text=True).strip()

    git("init", "-qb", "main")
    text = repo / "read-first.txt"
    text.write_text("".join(f"line {number}\n" for number in range(1, 211)), encoding="utf-8")
    (repo / "binary.txt").write_bytes(b"\xff")
    git("add", ".")
    git("commit", "-qm", "original pinned source")
    pin = git("rev-parse", "HEAD")
    (repo / "untracked.txt").write_text("untracked\n", encoding="utf-8")

    launcher = root / "offline-codex"
    launcher.write_text("#!" + sys.executable + "\n" + Path(__file__).with_name("fake_codex.py").read_text())
    launcher.chmod(0o700)
    os.environ["ASCIN_CODEX_BIN"] = str(launcher)

    with hub(repo, state) as admin:
        author = participant(admin, "author")
        other = participant(admin, "other")
        origin = author("/jobs/origin", OPEN)
        other("/jobs/other-origin", OPEN)
        assert origin["source_commits"] == {"coordination-source": pin}
        first = {"source_set": SOURCE_SET, "role": "coordination-source", "commit": pin,
                 "path": text.name, "start_line": 2, "end_line": 3, "reason": "Read the middle first"}
        second = {**first, "start_line": 1, "end_line": 1, "reason": "Then read the introduction"}
        ordered = [first, second]
        request = {"job": "hinted", "start_here": ordered}
        hinted = invoke(author, "open-hinted", TOOL, "origin", request)["result"]
        assert hinted == {**origin, "id": "hinted", "job_source_set": "job:hinted", "start_here": ordered}
        assert author("/jobs/hinted") == hinted
        reject(403, lambda: other("/jobs/hinted"))
        invoke(other, "other-retry", TOOL, "other-origin", request, "job outside scope")
        direct = author("/jobs/direct", {**OPEN, "start_here": ordered})

        admin("/source-sets/fixture-guide.v1", {"guide": {
            "repository": str(repo), "branch": "refs/heads/main", "operations": ["read"]}})
        before = job_records(state)
        invalid = (
            ([{**first, "role": "unknown-role"}], "outside caller authority"),
            ([{**first, "source_set": "fixture-guide.v1", "role": "guide"}], "outside caller authority"),
            ([{**first, "commit": "0" * 40}], "revision differs"),
            ([{**first, "unexpected": True}], "unknown field"),
            ([{**first, "start_line": 0}], "1 to 200 lines"),
            ([{**first, "start_line": 1, "end_line": 201}], "1 to 200 lines"),
            ([{**first, "start_line": 210, "end_line": 211}], "range exceeds the pinned file"),
            ([{**first, "path": "untracked.txt"}], "tracked UTF-8 file"),
            ([{**first, "path": "binary.txt"}], "tracked UTF-8 file"),
            ([first] * 33, "at most 32"),
            ([{**first, "reason": "x" * (512 * 1024)}], "source read byte limit"),
        )
        for index, (hints, error) in enumerate(invalid):
            job = f"invalid-{index}"
            invoke(author, f"open-{job}", TOOL, "origin",
                   {"job": job, "start_here": hints}, error)
        assert job_records(state) == before

        proposal = invoke(author, "proposal", "source.apply.v1", "origin",
                          {"base": pin, "patch": "--- a/read-first.txt\n+++ b/read-first.txt\n"
                                                 "@@ -1,4 +1,4 @@\n-line 1\n+candidate line\n"
                                                 " line 2\n line 3\n line 4\n"})
        candidate_pin = proposal["result"]["commit"]
        assert candidate_pin != pin
        text.write_text("new branch tip\n", encoding="utf-8")
        git("commit", "-qam", "advance branch")
        advanced = git("rev-parse", "HEAD")
        assert advanced != pin

        before = job_records(state)
        assert invoke(author, "retry-hinted", TOOL, "origin", request)["result"] == hinted
        for index, changed in enumerate((list(reversed(ordered)), [{**first, "reason": "changed"}, second], [])):
            invoke(author, f"conflict-{index}", TOOL, "origin",
                   {**request, "start_here": changed}, "different starting hints")
        assert author("/jobs/hinted") == hinted
        assert job_records(state) == before

        unhinted_request = {"job": "unhinted"}
        unhinted = invoke(author, "open-unhinted", TOOL, "origin", unhinted_request)["result"]
        assert unhinted == {**origin, "id": "unhinted", "job_source_set": "job:unhinted",
                            "source_commits": {"coordination-source": advanced}}
        assert author("/jobs/unhinted") == unhinted
        assert invoke(author, "retry-unhinted", TOOL, "origin", unhinted_request)["result"] == unhinted

        # New targets have the guide enrolled. The assignment starts on the
        # earlier origin and its tool set lacks the shared-source reader.
        invoke(admin, "bind-guide", "registry.register.v1", "origin",
               {"kind": "source-binding", "id": "fixture-guide.v1", "definition": OPEN})
        shared = {**first, "source_set": "fixture-guide.v1", "role": "guide", "commit": advanced,
                  "start_line": 1, "end_line": 1}
        guide = invoke(author, "open-shared", TOOL, "origin",
                       {"job": "shared", "start_here": [shared]})["result"]
        assert guide["start_here"] == [shared] and author("/jobs/shared") == guide

        candidate_hints = [{**item, "commit": candidate_pin} for item in ordered]
        steps = [
            [TOOL, {"job": "assignment-target", "candidate": proposal["id"], "start_here": candidate_hints}],
            ["source.read.v1", {"path": text.name}],
            ["receipt.inspect.v1", {"invocation": "assignment"}],
            [TOOL, {"job": "assignment-denied", "start_here": [shared]}],
        ]
        author("/invocations/assignment", {"job": "origin", "tool": "agent.provision.v1",
                                            "input": {"role": ROLE, "instructions": json.dumps(steps)}})
        assert wait(author, "assignment")["state"] == "failed"
        assignment = author("/assignments/assignment")
        open_call, read_call, self_call, denial_call = [author("/invocations/" + ident) for ident in assignment["calls"]]
        assert "source.query.v1" not in {tool["id"] for tool in assignment["settings"]["tools"]}
        assert open_call["caller"] == "assignment:assignment" and open_call["state"] == "succeeded", open_call
        assignment_job = open_call["result"]
        assert assignment_job["id"] == "assignment-target" and assignment_job["candidate"] == proposal["id"]
        assert assignment_job["receiver"] == RECEIVER and assignment_job["job_type"] == JOB_TYPE
        assert assignment_job["source_commits"] == {"coordination-source": candidate_pin}
        assert assignment_job["start_here"] == candidate_hints and author("/jobs/assignment-target") == assignment_job
        assert read_call["job"]["id"] == "assignment-target" and read_call["state"] == "succeeded", read_call
        assert read_call["result"]["commit"] == candidate_pin
        assert self_call["state"] == "succeeded", self_call
        assert self_call["result"]["start_here"] == candidate_hints, self_call
        assert denial_call["state"] == "failed" and "outside caller authority" in denial_call["detail"], denial_call

    before = job_records(state)
    with closing(sqlite3.connect(state / "coordination.sqlite")) as db, db:
        assert db.execute("SELECT job FROM assignment_context WHERE assignment='assignment'").fetchone() == (
            "assignment-target",)
        assert all(row[0] != "assignment-denied" for table in before for row in table)
        # Re-create the exact prior catalog row on the populated fixture.
        db.execute("UPDATE tools SET definition=json_remove(definition,'$.input_schema.properties.start_here') "
                   "WHERE id='job.open.v1'")
        db.execute("DELETE FROM role_completion WHERE role='managed-hints-fixture.v1'")
        db.execute("DELETE FROM agent_actions WHERE role='managed-hints-fixture.v1'")
        db.execute("DELETE FROM agent_roles WHERE id='managed-hints-fixture.v1'")
        db.execute("DELETE FROM job_actions WHERE tool='release.schema.v1'")
        db.execute("DELETE FROM tools WHERE id='release.schema.v1'")
        db.execute("DELETE FROM job_actions WHERE tool='release.publish.v2'")
        db.execute("DELETE FROM tools WHERE id='release.publish.v2'")
        db.execute("DROP TABLE mediator_log_events")
        db.execute("DROP VIEW scratch_acceptance_evidence")
        db.execute("DROP TABLE allowance_pauses")
        db.execute("DROP TABLE occurrence_handoffs")
        db.execute("DROP TABLE batch_followup_children")
        db.execute("DROP TABLE batch_followup_groups")
        db.execute("DROP TABLE batch_member_manifests")
        db.execute("DROP TABLE batch_case_occurrences")
        db.execute("DROP TABLE case_record_revisions")
        db.execute("DROP TABLE logical_cases")
        db.execute("DELETE FROM job_actions WHERE tool IN ('case.record.read.v1','case.record.update.v1')")
        db.execute("DELETE FROM tools WHERE id IN ('case.record.read.v1','case.record.update.v1')")
        db.execute("PRAGMA user_version=37")
    with hub(repo, state) as admin:
        assert admin("/jobs/direct") == direct
        assert admin("/jobs/hinted") == hinted
        assert admin("/jobs/unhinted") == unhinted
        job_open = next(tool for tool in admin("/tools") if tool["id"] == TOOL)
        assert job_open["input_schema"]["properties"]["start_here"]["type"] == "array"
    assert job_records(state) == before

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"flow"))
    from native_receiver import managed_hints
    from types import SimpleNamespace
    fixture_key = secrets.token_hex(32)
    credential = root/"managed-fixture.token"
    credential.write_text(fixture_key)
    fixture_source = repo/"managed-fixture.txt"
    fixture_source.write_text("First pinned line.\nSecond pinned line.\n")
    git("add",fixture_source.name)
    git("commit","-qm","Fixture source for installed checks")
    policy = {"credential_file":str(credential),"source_path":fixture_source.name}
    deployed = {"commit":git("rev-parse","HEAD"),"release":"fixture","generation":1,"artifact_sha256":"a"*64}
    with hub(repo, state) as admin:
        admin("/participants/managed-fixture", {"role":"managed-hints-fixture.v1","receiver":RECEIVER,
              "token_sha256":hashlib.sha256(fixture_key.encode()).hexdigest()})
        api = SimpleNamespace(url=admin.url)
        checked = managed_hints(api,policy,deployed,"fixture-case")
        assert all(checked[0].values()), checked
        assert checked == managed_hints(api,policy,deployed,"fixture-case")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="managed-job-open-") as directory:
        exercise(Path(directory))
