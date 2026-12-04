"""Prepare a reviewed Flow publication with the registered native release tools."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
from urllib.error import HTTPError

from ascin_flow import Client, digest


class ReleaseCheckFailed(RuntimeError):
    def __init__(self, receipt):
        self.receipt = receipt["id"]
        super().__init__(f"{self.receipt} failed: {receipt.get('detail')}")


def invoke(client, ident, job, tool, inputs=None):
    path = "/invocations/" + ident
    receipt = client.call("PUT", path, {"job": job, "tool": tool, "input": inputs})
    deadline = time.monotonic() + 1800
    while receipt["state"] in ("queued", "running") and time.monotonic() < deadline:
        time.sleep(1)
        receipt = client.call("GET", path)
    if tool == "coordination.check.v1" and receipt["state"] in ("queued", "running"):
        # A cold emulated guest can exceed one receiver poll window. The
        # delivery retries with the same invocation ID and keeps its reservation.
        raise TimeoutError(f"waiting for release check {ident}")
    if tool == "coordination.check.v1" and receipt["state"] == "failed":
        raise ReleaseCheckFailed(receipt)
    if receipt["state"] != "succeeded":
        raise RuntimeError(f"{ident} {receipt['state']}: {receipt.get('detail')}")
    return receipt


def reviewed_candidate(operator, publication, *, allow_preflight):
    receipt = operator.call("GET", "/invocations/" + publication)
    if receipt["state"] == "succeeded" and receipt["tool"] == "case.publish.v1":
        return receipt, receipt["result"]
    if (not allow_preflight or receipt["state"] != "succeeded"
            or receipt["tool"] != "coordination.preflight-build.v1"
            or not receipt["result"]["passed"] or not receipt.get("artifact_sha256")):
        raise ValueError("a successful reviewed candidate receipt is required")
    check = receipt["job"]["candidate"]
    review = operator.call("GET", "/invocations/" + check)
    result = review["result"]
    if (review["state"] != "succeeded" or review["tool"] != "case.check.v1"
            or not result["passed"] or result["commit"] != receipt["result"]["commit"]):
        raise ValueError("preflight does not match the reviewed source")
    return review, {**{key:result[key] for key in ("base", "commit", "tree", "patch", "regression")},
                    "check":check, "build":publication, "artifact_sha256":receipt["artifact_sha256"]}


def snapshot_input(coordinator, target, snapshot_id, *, expected=None):
    def selection(host):
        journal = json.loads((host/"journal.json").read_text())
        if journal["pending"]:
            raise TimeoutError("wait for confirmed datasets before taking a rehearsal snapshot")
        return journal["selected"]
    selected = selection(target)
    if expected and any(selected[key] != expected["release" if key == "release_id" else key]
                        for key in ("release_id","schema_version","generation","dataset_id","artifact_sha256")):
        raise ValueError("target changed before copying the reviewed migration baseline")
    if coordinator == target:
        return None
    control = selection(coordinator)
    incoming=coordinator/"datasets"/control["dataset_id"]/"rehearsal-inputs"
    incoming.mkdir(exist_ok=True)
    output=incoming/(snapshot_id+".sqlite")
    source=target/"datasets"/selected["dataset_id"]/"coordination.sqlite"
    if not output.exists():
        with tempfile.TemporaryDirectory(dir=incoming) as directory:
            copy=Path(directory)/"snapshot.sqlite"
            with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True)) as original, closing(sqlite3.connect(copy)) as staged:
                original.backup(staged)
            if selection(target) != selected or selection(coordinator) != control:
                raise ValueError("serving selection changed while copying the migration baseline")
            try:
                os.link(copy,output)
            except FileExistsError:
                pass
    return snapshot_id


def reviewed_schema(core, publication, candidate):
    run = "reviewed-schema-" + digest(publication)[:28]
    job = core.call("PUT", "/jobs/" + run, {"receiver":"ascin.coordination",
                   "job_type":"ascin.build-release.v1", "candidate":publication})
    if job["source_commits"]["coordination-source"] != candidate["commit"]:
        raise ValueError("schema inspection opened on a different reviewed candidate")
    receipt = invoke(core, run + "-smoke", run, "release.schema.v1", {"build":candidate["build"]})
    result = receipt["result"]
    if (any(result[key] != candidate[key] for key in ("commit", "artifact_sha256", "build"))
            or type(result["schema_version"]) is not int or result["schema_version"] < 1):
        raise ValueError("fresh schema observation differs from the reviewed executable")
    return {"receipt":receipt["id"], **{key:result[key] for key in
            ("commit", "artifact_sha256", "build", "schema_version", "migration_catalog")}}


def release_check_id(operator, run, attempt):
    if not attempt:
        return run + "-check"
    # A later retry may inherit a published manifest. Its check ID is immutable.
    try:
        release = operator.call("GET", "/releases/" + run)
    except HTTPError as error:
        if error.code != 404:
            raise
        # Before publication, reuse exactly one check per delivery. A new
        # authorized delivery after image repair must be able to run the suite.
        return run + "-check-" + digest(attempt)[:16]
    return release["manifest"]["check"]


def prepare(operator, builder, tester, deployer, publication, schema, previous, *,
            attempt=None, migrations=None, snapshot=None):
    _, candidate = reviewed_candidate(operator, publication, allow_preflight=True)
    commit = candidate["commit"]
    run = "release-" + digest([publication, schema, previous["release"], previous["schema_version"]] if previous
                              else [publication,schema,"fresh"])[:24]
    build_job, test_job, deploy_job = (run + "-" + purpose for purpose in ("build", "test", "stage"))
    for recipient in ("flow-native-builder", "flow-native-tester"):
        operator.call("PUT", f"/handoffs/{publication}/{recipient}", {})
    for actor, job in ((builder, build_job), (tester, test_job)):
        opened = actor.call("PUT", "/jobs/" + job, {"receiver": "ascin.coordination",
            "job_type": "ascin.build-release.v1", "candidate": publication})
        if opened["source_commits"]["coordination-source"] != commit:
            raise ValueError("Release job selected a different source pin")
    deployer.call("PUT", "/jobs/" + deploy_job, {"receiver": "ascin.coordination",
        "job_type": "ascin.deployment.v1"})
    checked = invoke(builder, release_check_id(operator, run, attempt), build_job, "coordination.check.v1")
    build = candidate.get("build")
    if build is None:
        build = invoke(builder, run + "-build", build_job, "coordination.build.v1")["id"]
    inputs = {"check":checked["id"], "build":build, "target":"linux-x86_64", "schema_version":schema,
              **({"migrations":migrations} if migrations else {})}
    if previous:
        inputs.update(previous_release=previous["release"],
                      compatible_from_schemas=[schema] if schema == previous["schema_version"] else [])
    release = invoke(builder,run,build_job,"release.publish.v1",inputs)
    for recipient in ("flow-native-tester", "flow-native-deployer"):
        builder.call("PUT", f"/handoffs/{release['id']}/{recipient}", {})
    inputs = {"release_id": release["id"]}
    invoke(tester, run + "-validate", test_job, "release.validate.v1", inputs)
    if previous:
        if snapshot:
            inputs["snapshot"]=snapshot
        rehearsal = run + "-rehearse"
        if attempt:
            record = operator.call("GET", "/releases/" + release["id"])
            manifest = record["manifest"]
            rehearsed = any(
                item["state"] == "succeeded"
                and evidence.get("release_id") == release["id"]
                and evidence.get("manifest_sha256") == record["manifest_sha256"]
                and evidence.get("artifact_sha256") == manifest["artifact_sha256"]
                and evidence.get("previous_release") == previous["release"]
                and evidence.get("migration", {}).get("from_schema") == previous["schema_version"]
                and evidence.get("migration", {}).get("to_schema") == schema
                and (not migrations or evidence.get("migration",{}).get("applied_migrations")==migrations)
                and (not snapshot or evidence.get("snapshot")==snapshot+".sqlite")
                and evidence.get("recovery", {}).get("strategy") ==
                    ("compatible-rollback" if schema==previous["schema_version"] else "restore-before-write-forward-after")
                for item in record["rehearsals"] for evidence in (item.get("evidence") or {},)
            )
            if not rehearsed:
                invoke(tester, rehearsal + "-" + digest(attempt)[:12], test_job, "migration.rehearse.v1", inputs)
        else:
            invoke(tester, rehearsal, test_job, "migration.rehearse.v1", inputs)
    stage = invoke(deployer, run + "-stage", deploy_job, "release.stage.v1",
                   {"publication": release["id"]})["result"]
    suite = {"check":checked["id"], "build":build, "commit":commit, "release":release["id"],
             "artifact_sha256":stage["artifact_sha256"]}
    return dict(stage, commit=commit, schema_version=schema, previous_release=previous["release"] if previous else None, suite=suite)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("publication", help="case.publish.v1 receipt ID")
    parser.add_argument("schema", type=int)
    args = parser.parse_args()
    operator, builder, tester, deployer = [
        Client(args.core, os.environ[name]) for name in
        ("ASCIN_TOKEN", "ASCIN_NATIVE_BUILDER_TOKEN", "ASCIN_NATIVE_TESTER_TOKEN",
         "ASCIN_NATIVE_DEPLOYER_TOKEN")]
    previous = operator.call("GET", "/hub")
    if not previous["release"]:
        raise ValueError("A launcher-confirmed baseline is required")
    print(json.dumps(prepare(operator, builder, tester, deployer, args.publication, args.schema, previous)))


if __name__ == "__main__":
    main()
