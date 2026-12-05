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
from runtime_probe import detailed_status, observe_status, operation_receipt


def reference(value):
    if not core_reference(value):
        raise ValueError("expected a scoped scenario reference")
    return value


def fixture_issue(request):
    """Stable case identity shared by fixture actions and scoped broker reads."""
    return "scenario-flow-" + digest([request[key] for key in
                                     ("batch", "issue", "target", "combined_recipe")])[:40]


class Fixture:
    def __init__(self, policy, request):
        url = urlsplit(policy["core"])
        if url.scheme != "http" or url.hostname != "127.0.0.1" or url.username or url.path not in ("", "/"):
            raise ValueError("Flow scenario actions require the enrolled loopback hub")
        self.policy, self.request = policy, request
        notice_only = request.get("operation") == "owner-notice"
        if notice_only:
            kind = request["arguments"]["kind"]
            notice = policy["notices"][kind]
            observer = Client(policy["core"], Path(notice.get("credential_file") or policy["observer_file"]).read_text().strip())
        else:
            self.owner = Client(policy["core"], Path(policy["credential_file"]).read_text().strip())
            observer = self.owner
        selected = observer.call("GET", "/hub")
        if (selected["hub"] != request["hub"] or selected["hub"] != policy["hub"] or selected["draining"]
                or any(selected[key] != request["target"][key] for key in ("generation", "release"))):
            raise ValueError("the enrolled disposable fixture is serving a different target")
        self.issue = fixture_issue(request)
        if not notice_only:
            self.job = reference(policy["fixture_job"])
            # Reading status does not need retained start state or write access.
            if request.get("operation") in (None, "start-flow", "batch-status"):
                self.state = Path(policy["state"]).resolve(strict=True)

    def start(self):
        if nested := self.policy.get("nested_flow"):
            from nested_fixture import NestedFixture
            nested = NestedFixture(nested)
            if nested.core != self.policy["core"] or nested.profile["hub"] != self.policy["hub"]:
                raise ValueError("nested Flow belongs to a different fixture hub")
            ready = nested.ready()
            if any(ready[key] != self.request["target"][key] for key in ("generation", "release")):
                raise ValueError("nested Flow is serving a different fixture revision")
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
        return observe_status(self.owner, self.issue, self.job)

    def batch_status(self, control):
        arguments = self.request["arguments"]
        if arguments not in ({"as":"observer"}, {"as":"unrelated"}):
            raise ValueError("batch status needs an observation identity and uses the current fixture's placement")
        if control.url != self.owner.url or not (self.state/(self.issue+".json")).is_file():
            raise ValueError("batch status requires the started fixture on this disposable hub")
        status, observed = self.status()
        job = (status.get("production_waiting",{}).get("placement") or {}).get("job")
        if not job:
            # A frozen batch can be reported after it leaves the waiting list.
            batches = status.get("production_batches",[])
            job = batches[-1].get("batch_job") if batches else None
        if not job:
            if status["state"] in ("blocked","cancelled"):
                raise ValueError("the fixture settled before placement")
            raise TimeoutError("waiting for the disposable fixture's batch placement")
        job = reference(job)
        draft = control.call("GET", "/batch-jobs/"+job)
        if draft["job"] != job or draft["issues"] != [self.issue]:
            raise ValueError("batch status may observe only a batch containing this fixture alone")
        observer = arguments["as"] == "observer"
        receipt = operation_receipt(control if observer else self.owner,reference(self.request["request_id"]),
                                    self.job,"flow.status.v1",{"issue":job},
                                    failure=None if observer else "issue outside caller job")
        result = receipt["result"] if receipt["state"] == "succeeded" else {"error":receipt["detail"]}
        if result.get("kind") == "batch" and (result.get("job") != job or result.get("members") != [self.issue]):
            raise ValueError("observed batch status is outside the fixture's scope")
        return {"status":result}, [observed,receipt["id"]]

    def stage(self):
        expected = self.request["arguments"]
        status, observed = self.status()
        for _ in range(2):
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
            if not status.get("steps_truncated"):
                break
            status, observed = detailed_status(self.owner, self.issue, self.job, status)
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
        if status.get("steps_truncated"):
            # An old gate can be outside the compact window on an idempotent replay.
            status, observed = detailed_status(self.owner, self.issue, self.job, status)
        if not any(decision["parent"] == gate and decision.get("decision_sha256", digest(decision.get("decision"))) == digest(answer)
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
        reader = Client(self.policy["core"], Path(notice.get("credential_file") or self.policy["observer_file"]).read_text().strip())
        link = reference(self.request["arguments"]["reference"])
        query = {"sender":"participant:"+reference(notice["sender"]), "issue":self.issue}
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
