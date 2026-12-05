#!/usr/bin/python3
"""Verify a normal Flow fixture against an enrolled disposable runtime."""
import argparse
import json
from pathlib import Path
import sys
import time

from ascin_flow import Client, COMPACT_STATUS_TOOL, digest, encode
from native_receiver import identifier


def operation(core, ident, job, tool, inputs):
    return operation_receipt(core, ident, job, tool, inputs)["result"]


def operation_receipt(core, ident, job, tool, inputs, *, failure=None):
    path = "/invocations/"+ident
    receipt = core.call("PUT",path,{"job":job,"tool":tool,"input":inputs})
    until = time.monotonic()+4
    while receipt["state"] in ("remote-queued","remote-running","queued","running"):
        if time.monotonic() >= until:
            raise TimeoutError("waiting for the installed Flow receiver")
        time.sleep(.25)
        receipt = core.call("GET",path)
    if receipt["state"] != "succeeded" and not (
            failure is not None and receipt["state"] == "failed" and receipt.get("detail") == failure):
        raise ValueError("Flow fixture operation failed: "+str(receipt.get("detail")))
    return receipt


def observe_status(core, issue, job):
    """Read without admission; one small durable receipt per observed transition."""
    from urllib.error import HTTPError
    try:
        status = core.call("GET", "/flow-status/"+identifier(issue))
    except HTTPError as error:
        if error.code == 404:
            raise TimeoutError("waiting for the installed compact status provider") from error
        raise
    revision = status.get("observation_revision")
    summary = {key:value for key,value in status.items() if key != "observation_revision"}
    if status.get("schema") != COMPACT_STATUS_TOOL or revision != digest(summary) or status.get("id") != issue:
        raise ValueError("compact status differs from its versioned observation")
    poll = "scenario-status-"+digest([issue, revision])[:40]
    try:
        receipt = operation_receipt(core, poll, job, COMPACT_STATUS_TOOL, {"issue":issue,"revision":revision})
    except ValueError as error:
        if str(error) == "Flow fixture operation failed: compact status revision changed":
            raise TimeoutError("waiting for a stable compact status revision") from error
        raise
    if receipt["result"] != status:
        raise ValueError("compact receipt differs from the observed status")
    return status, receipt["id"]


def detailed_status(core, issue, job, observation):
    """An explicit detail read, replayed for the same observation when needed."""
    ident = "scenario-detail-"+digest([issue,observation["observation_revision"]])[:40]
    from urllib.error import HTTPError
    for _ in range(4):
        try:
            receipt = operation_receipt(core, ident, job, "flow.status.v1", {"issue":issue})
        except HTTPError as error:
            if error.code != 410:
                raise
        else:
            if not receipt["result"].get("retired"):
                if receipt["result"].get("id") != issue:
                    raise ValueError("detailed status belongs to a different fixture")
                return receipt["result"], receipt["id"]
        # Retirement is explicit. A successor read has a stable new identity,
        # so unchanged waits still never create fresh snapshots repeatedly.
        ident = "scenario-detail-"+digest([issue,observation["observation_revision"],ident,"retired"])[:40]
    raise TimeoutError("detailed observation retired repeatedly; retry the current provider")


def probe(core, policy, binding):
    state = core.call("GET","/hub")
    if any(state[key] != binding[key] for key in ("hub","generation") + (("release",) if "release" in binding else ())):
        raise ValueError("Flow fixture is routed to a different installed target")
    if runtime := policy.get("runtime"):
        from runtime_install import Installer
        observed = Installer(runtime["root"], runtime["unit"], binding["hub"]).observe(
            binding["component"], binding["generation"])
        if observed is None or observed["source"] != binding["source"]:
            raise TimeoutError("waiting for the exact effective Flow runtime")
    fixture = "flow-runtime-"+digest(binding)[:32]
    job = identifier(policy["fixture_job"])
    operation(core,fixture,job,"flow.start.v1",{"request":policy["brief"]})
    status, _ = observe_status(core, fixture, job)
    if status.get("steps_truncated"):
        status, _ = detailed_status(core, fixture, job, status)
    if status["id"] != fixture:
        raise ValueError("Flow status belongs to a different fixture")
    expected = policy["expected"]
    if not isinstance(expected,list) or not expected:
        raise ValueError("enroll the expected installed handoffs before probing")
    receipts = []
    for stage in status["steps"]:
        report = (stage.get("receipt") or {}).get("report") or {}
        if (stage["stage"],report.get("outcome")) == tuple(expected[len(receipts)]):
            receipts.append(identifier(stage["receipt"]["report_id"]))
            if len(receipts) == len(expected):
                return {**binding,"issue":fixture,"passed":True,"receipts":receipts}
    if status["state"] in ("accepted","eligible","blocked"):
        raise ValueError("installed Flow finished without the required handoffs")
    raise TimeoutError("waiting for the required Flow handoffs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("policy",type=Path)
    args = parser.parse_args()
    policy = json.loads(args.policy.read_text())
    binding = json.load(sys.stdin)
    core = Client(policy["core"],Path(policy["credential_file"]).read_text().strip())
    try:
        result = probe(core,policy,binding)
    except TimeoutError:
        return 75
    print(encode(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
