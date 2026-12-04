"""Run reviewed multi-step scenarios through enrolled disposable actions."""
import json
from pathlib import Path
import re
import subprocess

from ascin_flow import digest, encode
from installed_checks import STEP_ID, scalar
from runtime_install import digest as file_digest, enrolled_command


UTILITY_ID = re.compile(r"utility\.[a-z][a-z0-9-]*(?:\.[a-z0-9-]+)*\.v[0-9]+")


def checked_action(actions, name):
    if not isinstance(actions, dict):
        raise ValueError("disposable scenario actions must be keyed by enrolled action name")
    action = actions.get(name)
    if not isinstance(action, dict) or set(action) - {"program", "config", "inputs", "fields", "receipt_tools"}:
        raise ValueError(f"enroll disposable scenario action {name}")
    result = {}
    for field in ("program", "config"):
        if field in action:
            item = action[field]
            path = Path(item) if isinstance(item, str) else Path()
            if not path.is_absolute() or not path.is_file():
                raise ValueError(f"scenario action {name} needs an enrolled absolute {field}")
            result[field] = str(path.resolve())
            result[field + "_sha256"] = file_digest(path.read_bytes())
        elif field == "program":
            raise ValueError(f"scenario action {name} needs an enrolled program")
    for field in ("inputs", "fields", "receipt_tools"):
        values = action.get(field)
        if (not isinstance(values, list) or len(values) > 32 or (not values and field != "inputs")
                or not all(isinstance(value, str) and re.fullmatch(r"[a-z][a-z0-9._-]{0,95}", value)
                           for value in values) or len(set(values)) != len(values)):
            raise ValueError(f"invalid {field} for disposable scenario action {name}")
        result[field] = values
    return result


def prepare(spec, assertions, actions, utilities=None):
    if not isinstance(spec, list) or len(spec) != len(assertions) or not 1 <= len(spec) <= 8:
        raise ValueError("a scenario needs one step for every required batch assertion")
    seen, bound = {}, {}
    for ident, step in zip(assertions, spec):
        if (not isinstance(step, dict) or set(step) != {"id", "action", "arguments", "field", "equals"}
                or step["id"] != ident or not isinstance(step["action"], str)
                or not (re.fullmatch(STEP_ID, step["action"]) or
                        len(step["action"]) <= 80 and UTILITY_ID.fullmatch(step["action"]))
                or not isinstance(step["field"], str)
                or not isinstance(step["arguments"], dict) or not scalar(step["equals"])):
            raise ValueError(f"invalid disposable scenario step {ident}")
        name = step["action"]
        if name.startswith("utility."):
            action = (utilities or {}).get(name)
            if action is None:
                raise ValueError(f"register and select disposable utility {name}")
            if (not set(action["required"]).issubset(step["arguments"])
                    or not any(isinstance(value, dict) for value in step["arguments"].values())):
                raise ValueError(f"utility {name} needs its required inputs and an earlier installed observation")
        else:
            action = checked_action(actions, name)
        if step["field"] not in action["fields"] or not set(step["arguments"]).issubset(action["inputs"]):
            raise ValueError(f"step {ident} uses arguments or a field outside the action policy")
        for value in step["arguments"].values():
            if scalar(value):
                continue
            if not (isinstance(value, dict) and set(value) in ({"from"}, {"from", "field"})
                    and isinstance(value["from"], str) and value["from"] in seen
                    and ("field" not in value or value["field"] in seen[value["from"]])):
                raise ValueError(f"step {ident} needs a scalar argument or an earlier enrolled field")
        seen[ident] = action["fields"]
        bound[step["action"]] = action
    return {"steps":spec, "actions":bound}


def run_utility(registry, action, request, arguments):
    implementation = action["implementation"]
    if (not set(action["required"]) <= arguments.keys() <= set(action["inputs"])
            or not all(scalar(value) for value in arguments.values())):
        raise ValueError("utility arguments are outside its enrolled schema")
    run_id = "batch-utility-" + digest([request, implementation])[:40]
    job = run_id + "-job"
    registry.call("PUT", "/jobs/" + job, {"receiver":"ascin.coordination",
                  "job_type":"use." + implementation["tool"]})
    receipt = registry.call("PUT", "/invocations/" + run_id,
                            {"job":job, "tool":implementation["tool"], "input":arguments,
                             "expected_tool_revision":implementation["revision"]})
    if receipt["state"] in ("queued", "running", "remote-queued", "remote-running"):
        raise TimeoutError("waiting for the approved batch utility")
    if (receipt.get("id") != run_id or receipt.get("tool") != implementation["tool"]
            or receipt.get("job", {}).get("id") != job or receipt["state"] != "succeeded"
            or receipt.get("implementation") != {key:implementation[key] for key in ("revision", "commit")}):
        raise ValueError("batch utility did not settle on the reviewed revision")
    fields = receipt.get("result")
    if (not isinstance(fields, dict) or not set(fields).issubset(action["fields"])
            or not all(scalar(value) for value in fields.values())):
        raise ValueError("batch utility returned invalid evidence")
    return fields, {"receipt":run_id, **implementation}


def observe(api, action, request, saved=None):
    ident = request["step"]
    if saved is None:
        command = enrolled_command(action["program"])
        for field in ("program", "config"):
            if field in action and file_digest(Path(action[field]).read_bytes()) != action[field+"_sha256"]:
                raise ValueError("an enrolled scenario action changed after batch review")
        if "config" in action:
            command.append(action["config"])
        reply = subprocess.run(command, input=encode(request), text=True, capture_output=True,
                               timeout=40, env={"PATH":"/usr/bin:/bin"})
        if reply.returncode == 75:
            raise TimeoutError(f"waiting for batch scenario assertion {ident}")
        if reply.returncode or len(reply.stdout.encode()) > 16384:
            raise ValueError(f"enrolled scenario action failed at {ident}")
        result = json.loads(reply.stdout)
    else:
        result = saved
    if (not isinstance(result, dict) or set(result) != {"request_id", "fields", "receipts"}
            or result["request_id"] != request["request_id"] or not isinstance(result["fields"], dict)
            or not set(result["fields"]).issubset(action["fields"])
            or not all(scalar(value) for value in result["fields"].values())
            or not isinstance(result["receipts"], list)
            or not 1 <= len(result["receipts"]) <= 16
            or not all(isinstance(ref, str) and re.fullmatch(r"[A-Za-z0-9-]{1,96}", ref)
                       for ref in result["receipts"])):
        raise ValueError(f"batch scenario assertion {ident} has no bounded evidence")
    receipts = []
    for ref in result["receipts"]:
        receipt = api.call("GET", "/invocations/"+ref)
        if (receipt.get("id") != ref or receipt.get("state") != "succeeded"
                or receipt.get("tool") not in action["receipt_tools"]):
            raise ValueError(f"batch scenario assertion {ident} lacks a settled enrolled receipt")
        receipts.append({"id":ref,"tool":receipt["tool"]})
    return result, receipts


def run(api, prepared, identity, ledger, *, read, retain, registry=None):
    observations = []
    values, fields = {}, {}
    for step in prepared["steps"]:
        ident = step["id"]
        action = prepared["actions"][step["action"]]
        arguments = {}
        for key, value in step["arguments"].items():
            if isinstance(value, dict):
                previous = value["from"]
                if "field" in value:
                    if value["field"] not in fields[previous]:
                        raise ValueError(f"batch scenario assertion {ident} lacks an earlier output")
                    value = fields[previous][value["field"]]
                else:
                    value = values[previous]
            arguments[key] = value
        request = {**identity, "operation":step["action"], "step":ident,
                   "request_id":"scenario-"+digest([identity, ident])[:48], "arguments":arguments}
        path = ledger/(request["request_id"]+".json")
        implementation = action.get("implementation")
        if implementation:
            if registry is None:
                raise ValueError("registered scenario utility requires Coordination")
            source_steps = {value["from"] for value in step["arguments"].values() if isinstance(value, dict)}
            inherited = [receipt for observation in observations if observation["id"] in source_steps
                         for receipt in observation["receipts"]]
            if not inherited:
                raise ValueError(f"utility {ident} has no installed source evidence")
            fields_result, utility = run_utility(registry, action, request, arguments)
            if step["field"] not in fields_result:
                raise ValueError(f"scenario utility {ident} returned invalid evidence")
            actual, expected = fields_result[step["field"]], step["equals"]
            if type(actual) is not type(expected) or actual != expected:
                raise ValueError(f"installed batch behavior failed assertion {ident}")
            observations.append({"id":ident, "action":step["action"], "field":step["field"],
                                 "observed":actual, "passed":True, "receipts":inherited,
                                 "utility":utility})
            values[ident], fields[ident] = actual, fields_result
            continue
        if path.exists():
            saved = read(path)
            if saved["request"] != request:
                raise ValueError("saved scenario operation has a different binding")
            saved = saved["result"]
        else:
            saved = None
        result, receipts = observe(api, action, request, saved)
        if step["field"] not in result["fields"]:
            raise ValueError(f"batch scenario assertion {ident} lacks the enrolled field")
        actual, expected = result["fields"][step["field"]], step["equals"]
        if type(actual) is not type(expected) or actual != expected:
            raise ValueError(f"installed batch behavior failed assertion {ident}")
        retain(path, {"request":request, "result":result})
        observations.append({"id":ident, "action":step["action"], "field":step["field"],
                             "observed":actual, "passed":True, "receipts":receipts})
        values[ident] = actual
        fields[ident] = result["fields"]
    return observations
