#!/usr/bin/python3
"""Enrolled actions for observing a disposable Flow case and its owner callbacks."""
import json
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit

from ascin_flow import Client, digest, encode
from native_batch import write_once
from originating_thread import core_reference, sign_enrollment
from runtime_probe import operation_receipt


def reference(value):
    if not core_reference(value):
        raise ValueError("expected a scoped scenario reference")
    return value


class Fixture:
    def __init__(self, policy, request):
        url = urlsplit(policy["core"])
        if url.scheme != "http" or url.hostname != "127.0.0.1" or url.username or url.path not in ("", "/"):
            raise ValueError("Flow scenario actions require the enrolled loopback hub")
        self.owner = Client(policy["core"], Path(policy["credential_file"]).read_text().strip())
        self.notice_readers = {
            kind: Client(policy["core"], Path(notice.get("credential_file") or policy["observer_file"]).read_text().strip())
            for kind, notice in policy.get("notices", {}).items()
        }
        self.policy, self.request = policy, request
        selected = self.owner.call("GET", "/hub")
        if (selected["hub"] != request["hub"] or selected["hub"] != policy["hub"] or selected["draining"]
                or any(selected[key] != request["target"][key] for key in ("generation", "release"))):
            raise ValueError("the enrolled disposable fixture is serving a different target")
        self.job = reference(policy["fixture_job"])
        self.issue = "scenario-flow-" + digest([request[key] for key in ("batch", "issue", "target", "combined_recipe")])[:40]
        self.state = Path(policy["state"]).resolve(strict=True)

    def start(self):
        retained = self.state/(self.issue+".json")
        brief = self.request["arguments"].get("brief", self.policy.get("brief"))
        if not isinstance(brief, str) or not brief.strip() or len(brief.encode()) > 4096:
            raise ValueError("the scenario requires a bounded plain-English fixture brief")
        if retained.exists():
            inputs = json.loads(retained.read_text())
            if inputs["request"] != brief:
                raise ValueError("the enrolled fixture case already has a different brief")
        else:
            inputs = {"request":brief}
            if enrollment := self.policy.get("originating_thread"):
                claim = {key:enrollment[key] for key in ("owner", "thread", "host", "app_user")}
                inputs["originating_thread"] = sign_enrollment(
                    {**claim, "job":self.job, "issue":self.issue}, enrollment["private_key"])
            write_once(retained, inputs)
        started = operation_receipt(self.owner, self.issue, self.job, "flow.start.v1", inputs)
        if started["result"].get("issue") != self.issue:
            raise ValueError("Flow did not admit this fixture")
        return {"issue":self.issue, "started":True}, [started["id"]]

    def status(self):
        # Polling needs a fresh receipt, while start, notice and continuation reuse their original identities.
        from time import time
        poll = "scenario-status-" + digest([self.issue, self.request["step"], int(time()) // 2])[:40]
        receipt = operation_receipt(self.owner, poll, self.job, "flow.status.v1", {"issue":self.issue})
        if receipt["result"].get("id") != self.issue:
            raise ValueError("status belongs to a different fixture")
        return receipt["result"], receipt["id"]

    def stage(self):
        expected = self.request["arguments"]
        status, observed = self.status()
        for step in status["steps"]:
            receipt = step["receipt"] or {}
            if (step["stage"] == expected["stage"]
                    and (receipt.get("report") or {}).get("outcome") == expected["outcome"]
                    and receipt.get("report_id")):
                fields = {"report":reference(receipt["report_id"]), "reached":True}
                if receipt.get("scope_gate"):
                    fields["gate"] = reference(receipt["id"])
                if expected.get("awaiting-owner") and ("gate" not in fields or status["state"] != "waiting"):
                    continue
                return fields, [observed, fields["report"]]
        if status["state"] in ("accepted", "eligible", "blocked", "cancelled"):
            raise ValueError("the fixture settled without the required stage")
        raise TimeoutError("waiting for the fixture's required stage")

    def continue_owner(self):
        gate = reference(self.request["arguments"]["gate"])
        path = "/occurrences/"+gate
        scope = self.owner.call("GET", path)
        answer = self.policy["answer"]
        if (scope["issue"] != self.issue or scope["origin_job"] != self.job or not scope.get("scope_gate")
                and scope["continuation"] != answer):
            raise ValueError("the owner decision is outside the enrolled fixture")
        self.owner.call("PUT", path+"/continue", answer)
        current = self.owner.call("GET", path)
        if current["continuation"] != answer:
            raise ValueError("the Core gate did not settle the enrolled owner's answer")
        status, observed = self.status()
        if not any(decision["parent"] == gate and decision["decision"] == answer
                   for decision in status["case_sources"]["owner_decisions"]):
            raise TimeoutError("waiting for Flow to record the owner's continuation")
        resumed = next((step["receipt"] for step in status["steps"] if step["receipt"]
                        and step["receipt"].get("parent") == gate and step["receipt"].get("report_id")), None)
        if not resumed:
            raise TimeoutError("waiting for the fixture to resume from the recorded decision")
        return {"continued":True, "gate":gate}, [
            observed, reference(current["report_id"]), reference(resumed["report_id"])]

    def notice(self):
        kind = self.request["arguments"]["kind"]
        enrollment = self.policy["originating_thread"]
        notice = self.policy["notices"][kind]
        reader = self.notice_readers[kind]
        link = reference(self.request["arguments"]["reference"])
        query = {"sender":"participant:"+reference(notice["sender"])}
        path = "/jobs/"+reference(notice["job"])+"/messages?"
        matches = []
        for _ in range(10):
            packets = reader.call("GET", path+urlencode(query))
            matches.extend(packet for packet in packets if packet["topic"] == notice["topic"]
                           and packet["body"].get("issue") == self.issue
                           and packet["body"].get(notice["reference_field"]) == link)
            if len(packets) < 100:
                break
            query["after"] = packets[-1]["position"]
        else:
            raise ValueError("the disposable notice log exceeds the fixture's read scope")
        if len(matches) > 1:
            raise ValueError("the fixture produced duplicate owner notices")
        if not matches:
            raise TimeoutError("waiting for the fixture's owner notice")
        message = matches[0]
        # Core caps the callback invocation ID at 59 characters in events::tick.
        call = "cb-"+digest([notice["subscription"], message["position"]])[:56]
        try:
            delivery = reader.call("GET", "/invocations/"+call)
        except HTTPError as error:
            if error.code in (403, 404):
                raise TimeoutError("waiting for the owner's delivery receipt") from error
            raise
        if delivery["state"] in ("queued","running","remote-queued","remote-running"):
            raise TimeoutError("waiting for the owner's delivery receipt")
        result = delivery.get("result") or {}
        if notice.get("transport") == "inbox":
            confirmed = result == {"stored":True, "notice":message["id"], "issue":self.issue,
                                   "reference":link, "destination":enrollment["thread"]}
        else:
            confirmed = result.get("thread") == enrollment["thread"] and bool(result.get("follow_up"))
        if (delivery["state"] != "succeeded" or delivery["job"]["id"] != notice["job"]
                or delivery["tool"] != notice["tool"] or result.get("notice") != message["id"] or not confirmed):
            raise ValueError("the delivery receipt does not confirm the intended destination and notice")
        return {"delivered":True, "notice":message["id"]}, [call]


def main():
    policy = json.loads(Path(sys.argv[1]).read_text())
    request = json.load(sys.stdin)
    try:
        fixture = Fixture(policy, request)
        action = {"start-flow":fixture.start, "flow-stage":fixture.stage,
                  "continue-owner":fixture.continue_owner, "owner-notice":fixture.notice}[request["operation"]]
        fields, receipts = action()
    except TimeoutError:
        return 75
    print(encode({"request_id":request["request_id"], "fields":fields, "receipts":receipts}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
