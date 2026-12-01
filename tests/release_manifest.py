"""Exercise release publication and an exact-binary smoke check through HTTP."""
from pathlib import Path
import hashlib
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

from git_pin import HUB, PROJECT, OPEN, hub


sys.path.insert(0, str(PROJECT / "src"))
from migration_snapshot import backup_database, snapshot_inventory, verify_continuity


def check_inventory(root, database):
    original = snapshot_inventory(database)
    for table, statement in (
        ("agent_profiles", "UPDATE agent_profiles SET model='different'"),
        ("agent_actions", "DELETE FROM agent_actions WHERE role='tester.v1'"),
        ("agent_roles", "DELETE FROM agent_roles WHERE id='tester.v1'"),
        ("tools", "UPDATE tools SET definition='{}'"),
        ("unclassified", "CREATE TABLE unclassified(id TEXT)"),
    ):
        damaged = root / (table + ".sqlite")
        backup_database(database, damaged)
        with sqlite3.connect(damaged) as db:
            db.execute(statement)
        try:
            verify_continuity(original, snapshot_inventory(damaged))
        except ValueError as error:
            assert table in str(error), error
        else:
            raise AssertionError(f"undetected change in {table}")


def check_seed_transitions(root, database):
    historical = root / "historical.sqlite"
    with sqlite3.connect(historical) as db, sqlite3.connect(database) as current:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("CREATE TABLE tools(id TEXT PRIMARY KEY, definition TEXT NOT NULL)")
        db.executemany("INSERT INTO tools VALUES (?, ?)", current.execute("SELECT * FROM tools"))
        db.execute("CREATE TABLE workspace(path TEXT NOT NULL)")
        db.execute("INSERT INTO workspace VALUES (?)", (str(root),))
        db.execute("CREATE TABLE calls(id TEXT PRIMARY KEY, tool TEXT REFERENCES tools(id), "
                   "state TEXT NOT NULL, detail TEXT, artifact_sha256 TEXT)")
        # Apply the project's migration scripts and compare each populated historical schema.
        scripts = {}
        for path in (PROJECT / "src").glob("*.sql"):
            sql = path.read_text()
            version = re.search(r"PRAGMA user_version=(\d+)", sql)
            if version:
                scripts[int(version[1])] = sql
        for version in range(1, len(scripts) + 1):
            if version == 28:
                db.execute("INSERT INTO jobs(id,receiver,job_type,source_set) SELECT 'preexisting',receiver,"
                           "job_type,source_set FROM receiver_bindings WHERE job_type='ascin.case.v1'")
            db.commit()
            before = snapshot_inventory(historical)
            db.executescript(scripts[version])
            verify_continuity(before, snapshot_inventory(historical))
            if version == 28:
                assert db.execute("SELECT s.id FROM source_sets s JOIN job_source_sets j ON j.source_set=s.id "
                                  "WHERE j.job='preexisting'").fetchall() == [("job:preexisting",)]


def invoke(api, invocation, job, tool, data, state="succeeded"):
    route = "/invocations/" + invocation
    payload = {"job": job, "tool": tool, "input": data}
    receipt = api(route, payload)
    deadline = time.monotonic() + 45
    while receipt["state"] in ("queued", "running") and time.monotonic() < deadline:
        time.sleep(.05)
        receipt = api(route)
    assert receipt["state"] == state, receipt
    assert api(route, payload) == receipt
    return receipt


def exercise(root):
    repo, state = root / "repository", root / "state"
    repo.mkdir()

    def commit(message):
        subprocess.run(["git", "-C", repo, "-c", "user.name=Fixture", "-c",
                        "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false",
                        "commit", "--allow-empty", "-qm", message], check=True)

    subprocess.run(["git", "-C", repo, "init", "-qb", "main"], check=True)
    commit("first")
    release_job = {**OPEN, "job_type": "ascin.release.v1"}
    with hub(repo, state) as api:
        api("/jobs/builder", OPEN)
        original = api("/jobs/publisher", release_job)
        api("/jobs/tester", release_job)
        commit("different pin")
        api("/jobs/mismatch", release_job)
    check_inventory(root, state / "coordination.sqlite")
    check_seed_transitions(root, state / "coordination.sqlite")
    # Seed known receipts in this disposable fixture. Use the actual test hub as the archived binary.
    with HUB.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    artifact = state / "artifacts" / digest
    shutil.copy2(HUB, artifact)
    with sqlite3.connect(state / "coordination.sqlite") as db:
        schema, = db.execute("PRAGMA user_version").fetchone()
        db.executemany(
            "INSERT INTO calls(id,tool,job,state,artifact_sha256) VALUES (?,?,?,'succeeded',?)",
            [("fixture-check", "coordination.check.v1", "builder", None),
             ("fixture-build", "coordination.build.v1", "builder", digest)],
        )
    inputs = {"check": "fixture-check", "build": "fixture-build",
              "target": "linux-x86_64", "schema_version": schema}
    with hub(repo, state) as api:
        for invocation, job, data, reason in (
            ("wrong-pin", "mismatch", inputs, "repository and pin"),
            ("wrong-target", "publisher", {**inputs, "target": "windows-x86_64"}, "release target"),
        ):
            result = invoke(api, invocation, job, "release.publish.v1", data, "failed")
            assert reason in result["detail"], result
        published = invoke(api, "release", "publisher", "release.publish.v1", inputs)["result"]
        assert published["manifest"]["source"]["commit"] == original["source_commits"]["coordination-source"]
        encoded = json.dumps(published["manifest"], sort_keys=True, separators=(",", ":"),
                             ensure_ascii=False).encode()
        assert hashlib.sha256(encoded).hexdigest() == published["manifest_sha256"]
        assert api("/releases/release") == {**published, "validations": [], "rehearsals": []}
        invoke(api, "same-job", "publisher", "release.validate.v1", {"release_id": "release"}, "failed")
        validated = invoke(api, "smoke", "tester", "release.validate.v1", {"release_id": "release"})["result"]
        assert validated["manifest_sha256"] == published["manifest_sha256"]
        assert validated["artifact_sha256"] == digest
        assert validated["smoke"]["receipt"]["state"] == "succeeded"
        with artifact.open("ab") as binary:
            binary.write(b"tampered")
        for call, tool, data in (("tampered-publish", "release.publish.v1", inputs),
                                 ("tampered-test", "release.validate.v1", {"release_id": "release"})):
            bad = invoke(api, call, "tester", tool, data, "failed")
            assert "artifact SHA-256 differs" in bad["detail"], bad
        try:
            api("/releases/tampered-publish")
        except HTTPError as error:
            assert error.code == 404
        else:
            raise AssertionError("failed publication produced a release")
        record = api("/releases/release")
        assert any(row["evidence"] == validated for row in record["validations"])
    with hub(repo, state) as api:
        assert api("/releases/release") == record


if __name__ == "__main__":
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="release-test-", dir=scratch) as tmp:
        exercise(Path(tmp))
