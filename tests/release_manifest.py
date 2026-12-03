"""Exercise release publication and an exact-binary smoke check through HTTP."""
from pathlib import Path
import hashlib
import json
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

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


def publication_reference(record):
    manifest = record["manifest"]
    return {"release_id": record["release_id"], "source_commit": manifest["source"]["commit"],
            "manifest_sha256": record["manifest_sha256"], "artifact_sha256": manifest["artifact_sha256"],
            "previous_release": manifest["previous_release"]}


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
        empty = api("/jobs/tester", release_job)
        assert "release_publications" not in empty
        commit("different pin")
        api("/jobs/revised-builder", OPEN)
        api("/jobs/mismatch", release_job)
    check_inventory(root, state / "coordination.sqlite")
    check_seed_transitions(root, state / "coordination.sqlite")
    # Seed known receipts in this disposable fixture. Use the actual test hub as the archived binary.
    with HUB.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    artifact = state / "artifacts" / digest
    shutil.copy2(HUB, artifact)
    revised_package = state / "revised-package"
    shutil.copy2(HUB, revised_package)
    with revised_package.open("ab") as binary:
        binary.write(b"revised package")
    with revised_package.open("rb") as binary:
        revised_digest = hashlib.file_digest(binary, "sha256").hexdigest()
    revised_package.rename(state / "artifacts" / revised_digest)
    with sqlite3.connect(state / "coordination.sqlite") as db:
        schema, = db.execute("PRAGMA user_version").fetchone()
        db.executemany(
            "INSERT INTO calls(id,tool,job,state,artifact_sha256) VALUES (?,?,?,'succeeded',?)",
            [("fixture-check", "coordination.check.v1", "builder", None),
             ("fixture-build", "coordination.build.v1", "builder", digest),
             ("fixture-repack", "coordination.build.v1", "builder", revised_digest),
             ("fixture-revised-check", "coordination.check.v1", "revised-builder", None),
             ("fixture-revised-build", "coordination.build.v1", "revised-builder", revised_digest)],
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
        prior = publication_reference(published)
        assert api("/jobs/publisher") == {**original, "release_publications": [prior]}
        assert api("/jobs/tester") == empty

        repacked = invoke(api, "repack", "publisher", "release.publish.v1",
                          {**inputs, "build": "fixture-repack", "previous_release": "release"})["result"]
        repack = publication_reference(repacked)
        history = [prior, repack]
        assert repack["previous_release"] == prior["release_id"]
        assert repack["artifact_sha256"] != prior["artifact_sha256"]
        assert api("/jobs/publisher", release_job)["release_publications"] == history

        revised = invoke(api, "release-revised", "mismatch", "release.publish.v1",
                         {**inputs, "check": "fixture-revised-check", "build": "fixture-revised-build",
                          "previous_release": "release"})["result"]
        successor = publication_reference(revised)
        assert successor["previous_release"] == prior["release_id"]
        for key in ("release_id", "source_commit", "manifest_sha256", "artifact_sha256"):
            assert successor[key] != prior[key]
        assert api("/jobs/mismatch")["release_publications"] == [successor]
        assert api("/jobs/publisher")["release_publications"] == history

        for recipient in ("authorized-reader", "unauthorized-reader"):
            token = secrets.token_hex(32)
            api("/participants/" + recipient, {"token_sha256": hashlib.sha256(token.encode()).hexdigest(),
                                              "role": "tester.v1", "receiver": OPEN["receiver"]})
            if recipient == "authorized-reader":
                api("/handoffs/release/" + recipient, {})
            request = Request(api.url + "/invocations/release", headers={"Authorization": "Bearer " + token})
            if recipient == "authorized-reader":
                with urlopen(request, timeout=10) as response:
                    received = json.load(response)["result"]
                manifest_bytes = json.dumps(received["manifest"], sort_keys=True, separators=(",", ":"),
                                            ensure_ascii=False).encode()
                assert hashlib.sha256(manifest_bytes).hexdigest() == prior["manifest_sha256"]
                with artifact.open("rb") as binary:
                    assert hashlib.file_digest(binary, "sha256").hexdigest() == received["manifest"]["artifact_sha256"]
            else:
                try:
                    with urlopen(request, timeout=10):
                        raise AssertionError("participant without a handoff accessed the release receipt")
                except HTTPError as error:
                    assert error.code == 403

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
        assert api("/jobs/publisher")["release_publications"] == history
        assert api("/jobs/mismatch")["release_publications"] == [successor]
        assert api("/jobs/tester") == empty


if __name__ == "__main__":
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="release-test-", dir=scratch) as tmp:
        exercise(Path(tmp))
