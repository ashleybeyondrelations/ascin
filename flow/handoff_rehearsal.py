"""Drive one real disposable maintenance case and check the receiver's fault evidence."""
import argparse
import hashlib
import json
import os
import re
import time
from urllib.error import HTTPError

import installed_checks as installed


PREFIX = "handoff-rehearsal-"
MARKER = "installed-handoff-rehearsal-v1"
BRIEF = (
    "For this disposable installed-check rehearsal, expose a read-only fixture_marker field "
    "with value installed-handoff-rehearsal-v1 in the serving /hub response. This is a same-schema "
    "change. Use fixture.handoff-marker.v1 to check the field and fixture.job-open.v1 to check "
    "that one isolated disposable job selects the installed source commit."
)
DECLINE = "Reviewer must resolve installed checks. Recipe bytes differ from the reviewed digest."
RECIPE = {
    "schema": installed.SCHEMA,
    "steps": [
        {"id": "marker", "operation": "fixture.handoff-marker.v1", "field": "fixture_marker", "equals": MARKER},
        {"id": "fixture", "operation": "fixture.job-open.v1", "field": "commit", "equals": {"bound": "commit"}},
    ],
}


def selected(issue, brief):
    return re.fullmatch(PREFIX + r"[0-9a-f]{16}", issue) is not None and brief == BRIEF


class ReceiverRehearsal:
    def __init__(self, core, db, owner):
        self.core, self.db, self.owner = core, db, owner
        db.execute("CREATE TABLE IF NOT EXISTS handoff_rehearsals(issue TEXT PRIMARY KEY, evidence TEXT NOT NULL)")

    def read(self, issue):
        row = self.db.execute("SELECT evidence FROM handoff_rehearsals WHERE issue=?", (issue,)).fetchone()
        return json.loads(row[0]) if row else None

    def save(self, issue, evidence):
        with self.db:
            self.db.execute("INSERT INTO handoff_rehearsals VALUES(?,?) ON CONFLICT(issue) "
                            "DO UPDATE SET evidence=excluded.evidence", (issue, json.dumps(evidence)))

    def tamper(self, work, checks, raw, reads):
        issue = checks["issue"]
        if not selected(issue, BRIEF):
            raise installed.HandoffError("Deployer", "Rehearsal requires a reserved disposable fixture case.")
        start = self.core.call("GET", "/invocations/" + issue)
        if (start.get("tool"), start.get("state"), start.get("caller"), (start.get("result") or {}).get("issue")) != (
                "flow.start.v1", "succeeded", "participant:" + self.owner, issue):
            raise installed.HandoffError("Deployer", "Rehearsal requires the enrolled fixture owner on this disposable route.")
        recipe = json.loads(raw)
        if recipe != RECIPE:
            raise installed.HandoffError("Tester", "Rehearsal requires the enrolled marker and isolated fixture job checks.")
        previous = self.read(issue)
        if previous and previous["challenge"] != work["id"]:
            raise installed.HandoffError("Deployer", "This fixture case already has a tamper challenge.")
        recipe["steps"][0]["equals"] += "-changed-after-review"
        changed = json.dumps(recipe).encode()
        try:
            installed.decode_recipe(changed, checks["recipe"], reads)
        except installed.HandoffError as error:
            if str(error) == DECLINE and not previous:
                self.save(issue, {"challenge": work["id"], "challenge_attempt": work["attempt"],
                                  "decline": str(error), "reviewed_sha256": checks["recipe"]["sha256"],
                                  "changed_sha256": hashlib.sha256(changed).hexdigest(),
                                  "build": checks["build"], "install_submissions": 0, "fixture_submissions": 0})
            raise
        raise installed.HandoffError("Deployer", "The reviewed digest did not reject changed recipe bytes.")

    def active(self, checks):
        evidence = self.read(checks["issue"])
        if evidence and (evidence["build"] != checks["build"]
                         or evidence["reviewed_sha256"] != checks["recipe"]["sha256"]):
            raise installed.HandoffError("Deployer", "Rehearsal is bound to its one reviewed build and recipe.")
        return evidence

    def submitting(self, checks, effect):
        evidence = self.active(checks)
        if evidence is None:
            return
        key = effect + "_submissions"
        if evidence[key]:
            raise installed.HandoffError("Deployer", f"Rehearsal refused a second {effect} submission.")
        evidence[key] += 1
        self.save(checks["issue"], evidence)

    def lose_reply(self, checks, effect, attempt, identity):
        evidence = self.active(checks)
        if evidence is None:
            return
        evidence[effect + "_lost_reply"] = {"attempt": attempt, "identity": identity}
        self.save(checks["issue"], evidence)
        raise TimeoutError(f"rehearsal dropped the {effect} reply after the effect settled")

    def finish(self, checks, observations, verification_attempt):
        evidence = self.active(checks)
        if evidence is None:
            return None
        fixture_ids = [step["fixture_job"] for step in observations if "fixture_job" in step]
        fixture = evidence.get("fixture_lost_reply", {})
        if (evidence["install_submissions"] != 1 or evidence["fixture_submissions"] != 1
                or not evidence.get("install_lost_reply") or fixture.get("attempt") != verification_attempt
                or not fixture.get("identity") or fixture_ids != [fixture["identity"]]):
            raise installed.HandoffError("Deployer", "Rehearsal did not reconcile one install and one fixture creation.")
        return evidence


def assert_completed(status):
    """Check settled Flow and receiver evidence from the existing case status operation."""
    stages = [step for step in status["steps"] if step["receipt"]]
    latest = {step["stage"]: step["receipt"] for step in stages}
    challenge, deploy, verify, acceptor = (
        latest[name] for name in ("RehearsalTamper", "Deploy", "Verify", "Acceptor")
    )
    if any(r["report"]["outcome"] != "passed" for r in (challenge, deploy, verify, acceptor)):
        raise ValueError("A required rehearsal stage did not pass.")
    observed, deployed = verify["observed"], deploy["observed"]
    checks, evidence = deployed["installed_checks"], observed["rehearsal"]
    if (not installed.operation_match(observed, deployed, checks) or not observed["passed"]
            or not installed.observations_match(RECIPE, observed)
            or checks["issue"] != status["id"] or checks["definition"] != status["digest"]
            or evidence["challenge"] != challenge["id"] or challenge.get("decline") != DECLINE
            or challenge.get("receiver_state") != "failed"
            or evidence["decline"] != DECLINE or evidence["reviewed_sha256"] != checks["recipe"]["sha256"]
            or evidence["changed_sha256"] == evidence["reviewed_sha256"] or evidence["build"] != checks["build"]
            or evidence["install_submissions"] != 1 or evidence["fixture_submissions"] != 1
            or evidence["install_lost_reply"]["identity"] != deployed["installation"]
            or observed["schema_version"] != deployed["schema_version"]
            or not evidence["fixture_lost_reply"]):
        raise ValueError("The settled receipts do not establish the required disposable rehearsal.")
    return {"case": status["id"], "acceptance": acceptor["report_id"],
            "deployment": deploy["id"], "verification": verify["id"],
            "probe_result": observed["probe_result"], "recipe": checks["recipe"], "build": checks["build"],
            "release": observed["release"], "generation": observed["generation"], "schema": observed["schema_version"],
            "baseline": checks["original"]["baseline"], "review": checks["reviewer"]["report"],
            "passing_check": checks["check"],
            "artifact_sha256": observed["artifact_sha256"], "rehearsal": evidence}


def main():
    from ascin_flow import Client

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("owner_job", help="existing disposable intake job with start and status grants")
    parser.add_argument("run", help="16 lowercase hex digits, reused to resume the same case")
    args = parser.parse_args()
    issue = PREFIX + args.run
    if not selected(issue, BRIEF):
        parser.error("run must be 16 lowercase hex digits")
    api = Client(args.core, os.environ["ASCIN_REHEARSAL_OWNER_TOKEN"])
    deadline = time.monotonic() + 600

    def submit(ident, tool, inputs):
        path = "/invocations/" + ident
        request = {"job": args.owner_job, "tool": tool, "input": inputs}
        receipt = api.call("PUT", path, request)
        while receipt["state"] in ("queued", "running", "remote-queued", "remote-running"):
            if time.monotonic() >= deadline:
                raise TimeoutError("Rehearsal window ended. Use the same run ID to read its progress.")
            time.sleep(1)
            receipt = api.call("GET", path)
        if receipt["state"] != "succeeded":
            raise ValueError(receipt.get("detail") or receipt["state"])
        return receipt["result"]

    submit(issue, "flow.start.v1", {"request": BRIEF})
    for _ in range(120):
        if time.monotonic() >= deadline:
            break
        try:
            status = api.call("GET", "/flow-status/"+issue)
        except HTTPError as error:
            if error.code == 404:
                time.sleep(1)
                continue
            raise
        if status["state"] == "accepted":
            # Read detailed evidence once after completion with a replayable identity.
            ident = issue+"-detail-"+status["observation_revision"][:12]
            status = submit(ident, "flow.status.v1", {"issue": issue})
            print(json.dumps(assert_completed(status), sort_keys=True))
            return
        if status["state"] in ("blocked", "waiting", "eligible"):
            raise ValueError(status["detail"] or status["state"])
        time.sleep(5)
    raise TimeoutError("Rehearsal window ended. Use the same run ID to read its progress.")


if __name__ == "__main__":
    main()
