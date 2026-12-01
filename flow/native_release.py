"""Prepare a reviewed Flow publication with the registered native release tools."""
import argparse
import json
import os
import time

from ascin_flow import Client, digest


def invoke(client, ident, job, tool, inputs=None):
    path = "/invocations/" + ident
    receipt = client.call("PUT", path, {"job": job, "tool": tool, "input": inputs})
    deadline = time.monotonic() + 1800
    while receipt["state"] in ("queued", "running") and time.monotonic() < deadline:
        time.sleep(1)
        receipt = client.call("GET", path)
    if receipt["state"] != "succeeded":
        raise RuntimeError(f"{ident} {receipt['state']}: {receipt.get('detail')}")
    return receipt


def prepare(operator, builder, tester, deployer, publication, schema, previous):
    receipt = operator.call("GET", "/invocations/" + publication)
    if receipt["tool"] != "case.publish.v1" or receipt["state"] != "succeeded":
        raise ValueError("A successful case publication is required")
    commit = receipt["result"]["commit"]
    run = "release-" + digest([publication, schema, previous["release"], previous["schema_version"]])[:24]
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
    checked = invoke(builder, run + "-check", build_job, "coordination.check.v1")
    build = receipt["result"].get("build")
    if build is None:
        build = invoke(builder, run + "-build", build_job, "coordination.build.v1")["id"]
    release = invoke(builder, run, build_job, "release.publish.v1", {
        "check": checked["id"], "build": build, "target": "linux-x86_64",
        "schema_version": schema, "previous_release": previous["release"],
        "compatible_from_schemas": [schema] if schema == previous["schema_version"] else []})
    for recipient in ("flow-native-tester", "flow-native-deployer"):
        builder.call("PUT", f"/handoffs/{release['id']}/{recipient}", {})
    inputs = {"release_id": release["id"]}
    invoke(tester, run + "-validate", test_job, "release.validate.v1", inputs)
    invoke(tester, run + "-rehearse", test_job, "migration.rehearse.v1", inputs)
    stage = invoke(deployer, run + "-stage", deploy_job, "release.stage.v1",
                   {"publication": release["id"]})["result"]
    return dict(stage, commit=commit, schema_version=schema, previous_release=previous["release"])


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
