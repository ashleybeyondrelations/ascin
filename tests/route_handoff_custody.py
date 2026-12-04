"""Isolated Core custody boundary rehearsal; no installed or natural-dispatch claim.

Run: python3 -ISB tests/route_handoff_custody.py [Core binary]
Persisted occurrence/assignment bindings are seeded after Core initializes its schema.
The normal HTTP artifact and source-check tools exercise real job authority. Selection
of those grants by Flow, report inspection by an assignment, and installed acceptance
remain separate integration obligations.
"""
from contextlib import closing
import hashlib
import json
import secrets
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from git_pin import fixture_repository, hub
from tool_revisions import wait


def run(root):
    repo = fixture_repository(root / "repo")
    (repo / "value.txt").write_text("before\n")
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=Fixture", "-c",
                    "user.email=fixture@localhost", "-c", "commit.gpgsign=false",
                    "commit", "-qm", "source baseline"], check=True)
    state = root / "state"

    def invoke(api, name, tool, job, inputs, error=None):
        api("/invocations/" + name, {"tool":tool, "job":job, "input":inputs})
        receipt = wait(api, name)
        assert receipt["state"] == ("failed" if error else "succeeded"), receipt
        if error:
            assert error in receipt["detail"], receipt
        return receipt

    with hub(repo, state) as api:
        for job in ("tester", "coder", "reviewer", "other-reviewer", "return-tester"):
            api("/jobs/" + job, {"receiver":"ascin.coordination", "job_type":"ascin.case.v1"})
        def artifact(name, content):
            return invoke(api, name, "artifact.put.v1", "tester",
                          {"content":content, "sha256":hashlib.sha256(content.encode()).hexdigest()})["result"]
        original = artifact("original", "from pathlib import Path\nassert Path('value.txt').read_text() == 'after\\n'\n")
        supplemental = artifact("supplemental", "from pathlib import Path\nassert len(Path('value.txt').read_text().strip()) == 5\n")
        unselected = artifact("unselected", "assert True\n")
        patch = artifact("patch", "--- a/value.txt\n+++ b/value.txt\n@@ -1 +1 @@\n-before\n+after\n")
        baseline = invoke(api, "original-baseline", "case.check.v1", "tester", {"regression":original})
        assert baseline["result"]["passed"] is False, baseline
        for name in ("fixture-flow", "tester", "coder", "reviewer"):
            api("/participants/"+name, {"role":"maintainer.v2", "receiver":"ascin.coordination",
                "token_sha256":hashlib.sha256(secrets.token_bytes(32)).hexdigest()})
        # Bind two Reviewer jobs to separate persisted cases and the same role/owner.
        # SQL creates fixture history only; it does not stand in for a successful dispatch.
        with closing(sqlite3.connect(state / "coordination.sqlite")) as db, db:
            assert db.execute("PRAGMA user_version").fetchone()[0] >= 42
            for case in ("case-a","case-b"):
                db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'artifact.put.v1','succeeded','tester','{}','{}')",(case,))
            for job, case, parent, role in (("tester","case-a",None,"Tester"),
                    ("coder","case-a","tester-assignment","Coder"),
                    ("reviewer","case-a","coder-assignment","Reviewer"),
                    ("return-tester","case-a","reviewer-assignment","Tester"),
                    ("other-reviewer","case-b",None,"Reviewer")):
                assignment = job + "-assignment"
                db.execute("UPDATE jobs SET owner=? WHERE id=?", (role.lower(),job))
                db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'agent.provision.v1','succeeded',?,'{}','{}')",(assignment,job))
                db.execute("INSERT INTO assignments(invocation,settings) VALUES(?,?)",(assignment,json.dumps({"id":role})))
                db.execute("INSERT INTO occurrences VALUES(?,?,?,?,?,?,?,NULL)",
                           (assignment,case,parent,"a"*64,"fixture-flow",role.lower(),json.dumps({"role":role})))
            for job in ("coder", "reviewer", "return-tester"):
                for reference in (original["invocation"], supplemental["invocation"], patch["invocation"], baseline["id"]):
                    db.execute("INSERT INTO occurrence_handoffs VALUES(?,?)",(job+"-assignment",reference))
            assert not (violations := db.execute("PRAGMA foreign_key_check").fetchall()), violations
        for job in ("coder", "reviewer", "return-tester"):
            for ref in (original, supplemental):
                read = invoke(api, job+"-read-"+ref["invocation"], "artifact.read.v1", job, ref)
                assert read["result"]["reference"] == ref
                check = invoke(api, job+"-check-"+ref["invocation"], "case.check.v1", job, {"regression":ref,"patch":patch})
                assert check["result"]["passed"], check
                assert check["result"]["regression"] == ref, check
                assert check["result"]["patch"] == patch, check
            invoke(api,job+"-unselected","artifact.read.v1",job,unselected,"artifact outside job authority")
        for ref in (original,supplemental):
            invoke(api,"other-check-denied-"+ref["invocation"],"case.check.v1","other-reviewer",
                   {"regression":ref,"patch":patch},"artifact outside job authority")
        for ref in (original,supplemental,patch):
            invoke(api,"other-denied-"+ref["invocation"],"artifact.read.v1","other-reviewer",ref,"artifact outside job authority")
    with hub(repo, state) as api:
        for ref in (original,supplemental):
            result = invoke(api,"restart-check-"+ref["invocation"],"case.check.v1","reviewer",{"regression":ref,"patch":patch})
            assert result["result"]["passed"], result
            invoke(api,"restart-other-denied-"+ref["invocation"],"artifact.read.v1","other-reviewer",ref,"artifact outside job authority")
    print(json.dumps({"classification":"isolated-source-core", "original_failed":baseline["id"],
        "scoped_roles":["Coder","Reviewer","returning Tester"], "restart":True,
        "same_role_other_case_denied":True,"unselected_denied":True,
        "natural_dispatch":False,"installed_acceptance":False}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="ascin-route-custody-") as folder:
        run(Path(folder))
