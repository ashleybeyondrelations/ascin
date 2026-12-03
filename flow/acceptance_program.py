"""Execute a case-authored test through a bounded disposable fixture broker."""
import json
import os
from pathlib import Path
import re
import resource
import select
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError

from ascin_flow import Client, digest, encode
from batch_scenario import observe, run_utility
from installed_checks import scalar, program_requirements


MAX_MESSAGE = 32768
MAX_OPERATIONS = 96
HTTP_PATH = re.compile(r"/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*")


class RetryableRead(ValueError):
    """A scoped read failed without changing the disposable target."""


class UncertainWrite(ValueError):
    """A disposable write has no settled outcome to reconcile automatically."""


def enrolled_routes(policy, item):
    scope = policy.get("identities", {}).get(item["identity"], {})
    return (route for route in scope.get("routes", [])
            if route["method"] == item["method"] and
            ("route" not in item or route.get("name", route["path"]) == item["route"]))


def validate_requirements(requirements, policy, actions, utilities):
    requirements = program_requirements(requirements)
    for item in requirements:
        operation = item["operation"]
        allowed = False
        if operation == "request":
            allowed = any("route" in item or re.fullmatch(route["path"], item["path"])
                          for route in enrolled_routes(policy, item))
        elif operation == "restart":
            allowed = bool(policy.get("restart"))
        elif operation == "fixture":
            allowed = item["action"] in policy.get("fixture", {}).get("actions", [])
        elif operation == "action":
            allowed = item["action"] in actions
        elif operation == "utility":
            allowed = item["tool"] in utilities
        if not allowed:
            raise ValueError("Program readiness: requirement is outside enrolled disposable capabilities: " + json.dumps(item))
    return requirements


def require_operation(requirements, request, policy=None):
    if requirements is None:
        return
    for requirement in requirements:
        if not all(request.get(key) == value for key, value in requirement.items() if key != "route"):
            continue
        if "route" not in requirement:
            return
        # A dynamic path can match only an independently enrolled route.
        path = request.get("path")
        if policy and isinstance(path, str) and HTTP_PATH.fullmatch(path) and any(
                re.fullmatch(route["path"], path) for route in enrolled_routes(policy, requirement)):
            return
    raise ValueError("test operation is outside the declared program requirements")


class FixtureBroker:
    def __init__(self, api, policy, binding, directory, retain, *, restart_unit=None, actions=None, requirements=None):
        self.api, self.policy, self.directory = api, policy, directory
        self.binding = binding
        self.retain, self.restart_unit = retain, restart_unit
        self.actions = actions or {}
        self.requirements = requirements

    def execute(self, ident, request):
        require_operation(self.requirements, request, self.policy)
        operation = request.get("operation")
        if operation == "request":
            return self.request(request)
        if operation == "restart" and set(request) == {"id", "operation"} and self.restart_unit:
            return self.restart(ident)
        if operation == "fixture" and set(request) == {"id","operation","action","arguments"}:
            return self.fixture(ident, request)
        if operation == "action" and set(request) == {"id","operation","action","arguments"}:
            name, arguments = request["action"], request["arguments"]
            action = self.actions.get(name) if isinstance(name, str) else None
            if (not action or not isinstance(arguments, dict) or not arguments.keys() <= set(action["inputs"])
                    or not all(scalar(value) for value in arguments.values())):
                raise ValueError("action is outside the reviewed disposable program")
            result, receipts = observe(self.api, action,
                {**self.binding, "combined_recipe":self.binding["recipe"], "request_id":ident,
                 "step":request["id"], "operation":name, "arguments":arguments})
            return {"fields":result["fields"], "receipts":receipts}
        raise ValueError("test operation is outside the enrolled disposable policy")

    def request(self, request):
        if set(request) - {"id","operation","identity","method","path","body"}:
            raise ValueError("invalid disposable API request")
        method, path, identity = (request.get(key) for key in ("method","path","identity"))
        if (method not in ("GET","PUT") or not isinstance(path,str) or not HTTP_PATH.fullmatch(path)
                or not isinstance(identity,str) or identity not in self.policy["identities"]
                or method == "GET" and "body" in request):
            raise ValueError("test request is outside the enrolled disposable policy")
        scope = self.policy["identities"][identity]
        if not any(method == route["method"] and re.fullmatch(route["path"],path) for route in scope["routes"]):
            raise ValueError("test request path is outside the enrolled identity scope")
        actor = Client(self.api.url,Path(scope["credential_file"]).read_text().strip())
        try:
            return {"status":200,"body":actor.call(method,path,request.get("body"))}
        except HTTPError as error:
            if error.code == 503:
                if method == "GET":
                    raise RetryableRead("The disposable read was temporarily unavailable.") from error
                raise TimeoutError("disposable API is temporarily unavailable") from error
            return {"status":error.code,"body":error.read(4096).decode(errors="replace")}
        except (URLError, ConnectionError, TimeoutError) as error:
            if method == "GET":
                raise RetryableRead("The disposable read did not receive a reply.") from error
            raise

    def restart(self, ident):
        def instance():
            return subprocess.check_output(["systemctl","--user","show","--property=InvocationID","--value",
                                            self.restart_unit],text=True,timeout=10).strip()

        path = self.directory/(ident+"-restart.json")
        current = instance()
        if not current:
            raise TimeoutError("waiting for a serving disposable Flow instance")
        if path.is_file():
            before = json.loads(path.read_text())["before"]
        else:
            before = current
            self.retain(path,{"before":before})
        if current == before:
            subprocess.run(["systemctl","--user","restart",self.restart_unit],check=True,timeout=25)
        current = instance()
        if not current or current == before:
            raise TimeoutError("waiting for disposable Flow to restart")
        return {"before":before,"after":current}

    def fixture(self, ident, request):
        enrollment = self.policy.get("fixture")
        if (not enrollment or not isinstance(request["action"],str) or request["action"] not in enrollment["actions"]
                or not isinstance(request["arguments"],dict)):
            raise ValueError("test fixture is outside the enrolled disposable policy")
        from scenario_flow import Fixture
        policy = json.loads(Path(enrollment["configuration"]).read_text())
        if policy["core"] != self.api.url or policy["hub"] != self.policy["hub"]:
            raise ValueError("fixture belongs to a different disposable hub")
        fixture = Fixture(policy,{**self.binding,"request_id":ident,"arguments":request["arguments"],
                                  "combined_recipe":self.binding["recipe"]})
        actions = {"start-flow":fixture.start,"flow-stage":fixture.stage,
                   "continue-owner":fixture.continue_owner,"owner-notice":fixture.notice}
        fields, receipts = actions[request["action"]]()
        return {"fields":fields,"receipts":receipts}


def use_utility(registry, utilities, binding, ident, request, completed):
    if set(request) != {"id", "operation", "tool", "arguments"}:
        raise ValueError("invalid disposable utility call")
    tool, inputs = request["tool"], request["arguments"]
    if not isinstance(tool, str) or tool not in utilities or not isinstance(inputs, dict):
        raise ValueError("utility is outside the reviewed program")
    arguments, sources = {}, {}
    for key, value in inputs.items():
        if scalar(value):
            arguments[key] = value
            continue
        if (not isinstance(value, dict) or set(value) != {"from", "field"}
                or not all(isinstance(item, str) for item in value.values())
                or value["from"] not in completed):
            raise ValueError("utility inputs must reference an earlier observation field")
        source = completed[value["from"]]
        if source["request"]["operation"] not in ("request", "fixture", "action"):
            raise ValueError("utility inputs must cite disposable observations")
        observed = source["result"]
        fields = observed.get("fields", observed.get("body")) if isinstance(observed, dict) else None
        if not isinstance(fields, dict) or value["field"] not in fields:
            raise ValueError("utility input field was not observed")
        arguments[key] = fields[value["field"]]
        sources[value["from"]] = source["id"]
    if not sources:
        raise ValueError("a disposable utility must consume an earlier observation")
    fields, receipt = run_utility(registry, utilities[tool], {"binding":binding, "id":ident,
                                  "sources":sources, "arguments":inputs}, arguments)
    return {"fields":fields, "utility":receipt, "observations":list(sources.values())}


def limits():
    resource.setrlimit(resource.RLIMIT_AS, (256 << 20, 256 << 20))
    resource.setrlimit(resource.RLIMIT_CPU, (20, 21))
    resource.setrlimit(resource.RLIMIT_FSIZE, (1 << 20, 1 << 20))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def run(source, binding, assertions, *, execute, retain, directory, utility=None):
    """The program sees a private protocol, never the target token or host filesystem."""
    directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=directory) as files:
        entry = Path(files)/"recipe.py"
        entry.write_text(source, encoding="utf-8")
        args = ["/usr/bin/bwrap","--unshare-user","--unshare-all","--disable-userns",
                "--die-with-parent","--new-session","--clearenv","--cap-drop","ALL",
                "--ro-bind","/usr","/usr","--symlink","usr/lib","/lib","--symlink","usr/lib64","/lib64",
                "--ro-bind",entry,"/recipe.py","--size",str(16 << 20),"--tmpfs","/tmp",
                "--chdir","/","--","/usr/bin/python3","-ISBu","/recipe.py"]
        with tempfile.TemporaryFile() as errors, subprocess.Popen(
                args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                preexec_fn=limits) as process:
            try:
                return exchange(process, binding, assertions, execute, retain, directory, utility)
            finally:
                if process.poll() is None:
                    process.kill()


def exchange(process, binding, assertions, execute, retain, directory, utility=None):
    deadline = time.monotonic() + 50
    completed = {}
    buffer = b""

    def reply(value):
        packet = encode(value).encode()+b"\n"
        if len(packet) > MAX_MESSAGE:
            raise ValueError("disposable test response exceeds the recipe protocol limit")
        process.stdin.write(packet)
        process.stdin.flush()

    def message():
        nonlocal buffer
        while b"\n" not in buffer:
            remaining = deadline-time.monotonic()
            if remaining <= 0 or not select.select([process.stdout], [], [], remaining)[0]:
                raise ValueError("disposable test program exceeded its deadline")
            chunk = os.read(process.stdout.fileno(), 8192)
            if not chunk:
                raise ValueError("disposable test program exited without its assertions")
            buffer += chunk
            if len(buffer.split(b"\n",1)[0]) > MAX_MESSAGE:
                raise ValueError("disposable test message exceeds the recipe protocol limit")
        line, buffer = buffer.split(b"\n",1)
        return json.loads(line)

    reply({"binding":binding, "assertions":assertions})
    for _ in range(MAX_OPERATIONS+1):
        request = message()
        if not isinstance(request, dict):
            raise ValueError("disposable recipe messages must be objects")
        if set(request) == {"assertions"}:
            results = request["assertions"]
            if (not isinstance(results, list) or len(results) != len(assertions)
                    or any(not isinstance(step, dict) or set(step) != {"id","passed","evidence"}
                           or step["id"] != assertion or step["passed"] is not True
                           or not isinstance(step["evidence"], list) or not step["evidence"]
                           or not all(isinstance(ref, str) and ref in completed for ref in step["evidence"])
                           for step, assertion in zip(results, assertions))):
                raise ValueError("disposable test did not prove every required assertion with operation evidence")
            process.stdin.close()
            try:
                if process.wait(timeout=max(1, deadline-time.monotonic())):
                    raise ValueError("disposable test program did not exit successfully")
            except subprocess.TimeoutExpired as error:
                raise ValueError("disposable test program exceeded its deadline") from error
            evidence = {receipt["id"]:receipt for receipt in completed.values()}
            verified = []
            for step in results:
                receipts = {}
                for ref in step["evidence"]:
                    receipt = completed[ref]
                    if receipt["request"]["operation"] == "utility":
                        for observed in receipt["result"]["observations"]:
                            receipts[observed] = evidence[observed]
                    receipts[receipt["id"]] = receipt
                verified.append({"id":step["id"],"passed":True,"receipts":list(receipts.values())})
            return verified
        step = request.get("id")
        if (not isinstance(step,str) or not re.fullmatch(r"[a-z][a-z0-9-]{0,39}",step)
                or step in completed or len(completed) >= MAX_OPERATIONS):
            raise ValueError("disposable test operation needs a unique stable ID")
        invocation = "test-"+digest([binding,step])[:40]
        path = directory/(invocation+".json")
        if path.is_file():
            saved = json.loads(path.read_text())
            if saved["request"] != request:
                raise ValueError("a retry changed the disposable test operation")
            result = saved["result"]
        else:
            if request.get("operation") == "utility":
                if utility is None:
                    raise ValueError("this disposable program has no reviewed utilities")
                result = utility(invocation, request, completed)
            else:
                raw_write = request.get("operation") == "request" and request.get("method") == "PUT"
                if raw_write:
                    # Raw writes have no general reconciliation contract. If we lose
                    # the reply after sending one, retain the intent and hold.
                    intent = path.with_suffix(".pending.json")
                    if intent.exists():
                        raise UncertainWrite(f"Disposable write {step} needs reconciliation before retry.")
                    retain(intent, {"request":request})
                try:
                    result = execute(invocation,request)
                except (URLError, ConnectionError, TimeoutError) as error:
                    if raw_write:
                        raise UncertainWrite(f"Disposable write {step} needs reconciliation before retry.") from error
                    raise
            retain(path,{"request":request, "result":result})
        completed[step] = {"id":invocation,"tool":"disposable.test-operation","request":request,"result":result}
        reply(result)
    raise ValueError("disposable test program exceeded its operation limit")
