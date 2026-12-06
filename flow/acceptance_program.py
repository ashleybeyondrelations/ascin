"""Execute a case-authored test through a bounded disposable fixture broker.

Generated programs may import evidence_verification.verify_context_read. The
runner exposes that packaged helper alone; programs supply independently
admitted expected bindings and consume authorized public receipt observations.
"""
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
HTTP_PATH = re.compile(r"(?:/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*|"
                       r"/jobs/[A-Za-z0-9_-]+/latest/[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+)")


class RetryableRead(ValueError):
    """A scoped read failed without changing the disposable target."""


class UncertainWrite(ValueError):
    """A disposable write has no settled outcome to reconcile automatically."""


def checked_fixture_policy(policy, requirements=None):
    """Freeze effective fixture policy without reading credentials or signing keys."""
    enrollment = policy.get("fixture")
    if not enrollment:
        return policy
    path = Path(enrollment["configuration"]).resolve(strict=True)
    if not path.is_file() or path.stat().st_size > 131072:
        raise ValueError("fixture configuration must be a bounded enrolled file")
    configuration = json.loads(path.read_text())
    # Configuration accepts capability references, never embedded secrets.
    def no_secrets(value):
        if isinstance(value, dict):
            if set(value) & {"token", "password", "secret", "private_key_content", "credentials"}:
                raise ValueError("fixture configuration must reference credentials, not embed them")
            for item in value.values():
                no_secrets(item)
        elif isinstance(value, list):
            for item in value:
                no_secrets(item)
    no_secrets(configuration)
    snapshot = {"configuration_sha256":digest(configuration)}
    starts_nested = requirements is None or any(item.get("operation") == "fixture"
                    and item.get("action") == "start-flow" for item in requirements)
    if starts_nested and (nested := configuration.get("nested_flow")):
        from nested_fixture import NestedFixture
        snapshot["nested_profile_sha256"] = NestedFixture(nested).fingerprint()
    return {**policy,"fixture":{**enrollment, **snapshot}}


def declared_inbox_readers(policy, requirements):
    """Resolve positive inbox prerequisites from installer-owned route metadata."""
    readers = set()
    for item in requirements or []:
        if item.get("operation") != "request" or item.get("method") != "GET":
            continue
        for route in enrolled_routes(policy, item):
            if "path" in item and not re.fullmatch(route["path"], item["path"]):
                continue
            readiness = route.get("readiness")
            if readiness is not None:
                if not isinstance(readiness, dict) or set(readiness) != {"inbox"}:
                    raise ValueError("Program readiness: invalid enrolled inbox prerequisite")
                notice = readiness["inbox"]
            elif (policy.get("fixture", {}).get("configuration") and route.get("fixture_case")
                  and item["identity"] in ("scope", "acceptance")
                  and route.get("name") == item["identity"]+"-inbox"):
                # Recheck an older installed policy without changing its digest.
                notice = item["identity"]
            else:
                continue
            if notice not in ("scope", "acceptance"):
                raise ValueError("Program readiness: invalid enrolled inbox kind")
            readers.add((item["identity"], notice, route["path"], item.get("path")))
    return readers


def check_inbox_reader(configuration, kind, credential_file, *, route=None, requested_path=None):
    notice = configuration.get("notices", {}).get(kind)
    if not isinstance(notice, dict) or not all(isinstance(notice.get(key), str) for key in ("sender", "job")):
        raise ValueError("Program readiness: configured inbox reader is missing: "+kind)
    if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", notice["job"]):
        raise ValueError("Program readiness: invalid configured inbox job")
    collection = "/jobs/"+notice["job"]+"/messages"
    latest = "/jobs/"+notice["job"]+"/latest/"
    if (route is not None and not re.fullmatch(route, collection)
            and not route.startswith(collection+"/") and not route.startswith(latest)):
        raise ValueError("Program readiness: inbox route differs from the configured job")
    if (requested_path is not None and requested_path != collection
            and not requested_path.startswith(collection+"/") and not requested_path.startswith(latest)):
        raise ValueError("Program readiness: declared inbox path differs from the configured job")
    reader = Client(configuration["core"], Path(credential_file).read_text().strip())
    identity = reader.call("GET", "/registry")
    if identity.get("participant") != notice["sender"]:
        raise ValueError("Program readiness: callback reader has the wrong Core identity: "+kind)
    # The normal history API authorizes job ownership before reading. An after
    # position beyond every SQLite packet ID proves access without reading any
    # past packet or waiting for a future notice. Never return packet contents.
    packets = reader.call("GET", "/jobs/"+notice["job"]+"/messages?after=9223372036854775807")
    if packets != []:
        raise ValueError("Program readiness: inbox access probe must be empty")


def notice_credential(configuration, kind):
    notice = configuration.get("notices", {}).get(kind)
    if not isinstance(notice, dict):
        raise ValueError("Program readiness: configured callback reader is missing")
    credential = notice.get("credential_file") or configuration.get("observer_file")
    if not isinstance(credential, str) or not credential:
        raise ValueError("Program readiness: configured callback credential is missing")
    return credential


def check_fixture_readiness(policy, requirements):
    """Check live scoped prerequisites; this never enrolls or starts services."""
    fixture_actions = {item.get("action") for item in requirements or [] if item.get("operation") == "fixture"}
    inbox_readers = declared_inbox_readers(policy, requirements)
    if not fixture_actions and not inbox_readers:
        return
    enrollment = policy.get("fixture")
    if not enrollment:
        raise ValueError("Program readiness: fixture prerequisites require enrolled configuration")
    configuration = json.loads(Path(enrollment["configuration"]).read_text())
    if configuration.get("hub") != policy.get("hub"):
        raise ValueError("Program readiness: fixture belongs to a different hub")
    stages = {item["stage"] for item in requirements if item.get("operation") == "fixture"
              and item.get("action") == "flow-stage" and "stage" in item}
    needs_delivery = bool(stages & {"Compile", "InspectMigration", "RehearseMigration", "Deploy", "Verify", "Acceptor", "Batcher"})
    nested = configuration.get("nested_flow")
    if needs_delivery and "start-flow" in fixture_actions and not nested:
        raise ValueError("Program readiness: the declared nested Flow stage requires an enrolled compiler and delivery target")
    if nested and "start-flow" in fixture_actions:
        from nested_fixture import NestedFixture
        selected = NestedFixture(nested)
        if selected.core != configuration["core"] or selected.profile["hub"] != configuration["hub"]:
            raise ValueError("Program readiness: nested fixture belongs to a different hub")
        selected.ready()
    owner_actions = fixture_actions & {"start-flow", "flow-stage", "continue-owner", "batch-status"}
    if owner_actions:
        actor = Client(configuration["core"],Path(configuration["credential_file"]).read_text().strip())
        identity = actor.call("GET", "/registry")
        if (identity.get("participant") != "disposable-callback-owner" or identity.get("receiver") != "flow"
                or [role.get("id") for role in identity.get("agent_roles", [])] != ["monitor.v1"]):
            raise ValueError("Program readiness: fixture owner has the wrong Core identity")
        tools = []
        if "start-flow" in fixture_actions:
            tools.append("flow.start.v1")
        if fixture_actions & {"flow-stage", "continue-owner", "batch-status"}:
            tools.extend(("flow.status.v1", "flow.status.compact.v1"))
        grants = actor.call("GET", "/grants") if tools else []
        now = time.time()
        for tool in tools:
            if not any(grant["recipient"] == "disposable-callback-owner" and grant["tool"] == tool
                       and grant.get("job") in (None,configuration["fixture_job"])
                       and grant.get("input") is None and not grant.get("revoked_by")
                       and not grant.get("single_use") and not grant.get("used_by")
                       and (grant.get("expires") is None or grant["expires"] > now) for grant in grants):
                raise ValueError("Program readiness: fixture owner grant is unavailable: "+tool)
    checked = set()
    for identity,kind,route,requested_path in sorted(inbox_readers, key=repr):
        credential = policy["identities"][identity]["credential_file"]
        check_inbox_reader(configuration, kind, credential, route=route, requested_path=requested_path)
        checked.add((kind, credential))
    if "owner-notice" in fixture_actions:
        notices = configuration.get("notices", {})
        kinds = {item["kind"] for item in requirements if item.get("operation") == "fixture"
                 and item.get("action") == "owner-notice" and "kind" in item}
        if not kinds <= notices.keys():
            raise ValueError("Program readiness: the declared callback reader is missing")
        for kind in sorted(kinds):
            credential = notice_credential(configuration, kind)
            if (kind, credential) not in checked:
                check_inbox_reader(configuration, kind, credential)
                checked.add((kind, credential))
        unqualified = any(item.get("operation") == "fixture" and item.get("action") == "owner-notice"
                          and "kind" not in item for item in requirements)
        if unqualified and not checked:
            # Existing programs did not declare a kind. Prove at least one
            # configured reader now; the concrete kind is checked before use.
            for kind in sorted(set(notices) & {"scope", "acceptance"}):
                try:
                    credential = notice_credential(configuration, kind)
                    check_inbox_reader(configuration, kind, credential)
                except (OSError, ValueError, KeyError):
                    continue
                break
            else:
                raise ValueError("Program readiness: no enrolled callback reader is available")


def enrolled_routes(policy, item):
    scope = policy.get("identities", {}).get(item["identity"], {})
    return (route for route in scope.get("routes", [])
            if route["method"] == item["method"] and
            ("route" not in item or route.get("name", route["path"]) == item["route"]))


def validate_requirements(requirements, policy, actions, utilities, *, rehearsal=False):
    requirements = program_requirements(requirements)
    for item in requirements:
        operation = item["operation"]
        allowed = False
        if operation == "request":
            allowed = any("route" in item or re.fullmatch(route["path"], item["path"])
                          for route in enrolled_routes(policy, item))
        elif operation == "restart":
            allowed = bool(policy.get("restart"))
        elif operation == "rehearsal":
            allowed = rehearsal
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
        if not all(request.get(key) == value for key, value in requirement.items() if key not in {"route", "stage", "kind"}):
            continue
        if not all(isinstance(request.get("arguments"), dict) and request["arguments"].get(key) == requirement[key]
                   for key in ("stage", "kind") if key in requirement):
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
    def __init__(self, api, policy, binding, directory, retain, *, restart_unit=None, restart_service=None,
                 actions=None, requirements=None):
        self.api, self.policy, self.directory = api, policy, directory
        self.binding = binding
        self.retain, self.restart_unit = retain, restart_unit
        self.restart_service = restart_service
        self.actions = actions or {}
        self.requirements = requirements

    def execute(self, ident, request):
        require_operation(self.requirements, request, self.policy)
        operation = request.get("operation")
        if operation == "request":
            return self.request(request)
        if (operation == "restart" and set(request) == {"id", "operation"}
                and (self.restart_unit or self.restart_service)):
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
        if (method not in ("GET","PUT","DELETE") or not isinstance(path,str) or not HTTP_PATH.fullmatch(path)
                or not isinstance(identity,str) or identity not in self.policy["identities"]
                or method in ("GET", "DELETE") and "body" in request):
            raise ValueError("test request is outside the enrolled disposable policy")
        scope = self.policy["identities"][identity]
        if not any(method == route["method"] and re.fullmatch(route["path"],path) for route in scope["routes"]):
            raise ValueError("test request path is outside the enrolled identity scope")
        actor = Client(self.api.url,Path(scope["credential_file"]).read_text().strip())
        try:
            # These reusable identities own multiple fixtures. Enrolled case routes
            # are narrowed again to this immutable recipe/case binding.
            scoped = any(route.get("fixture_case") and method == route["method"]
                         and re.fullmatch(route["path"], path) for route in scope["routes"])
            issue = None
            if scoped:
                from scenario_flow import fixture_issue
                issue = fixture_issue({**self.binding, "combined_recipe":self.binding["recipe"]})
                if method != "GET":
                    gate = actor.call("GET", path.rsplit("/", 1)[0])
                    if gate.get("issue") != issue:
                        return {"status":403,"body":"outside fixture case"}
            inbox_query = scoped and method == "GET" and re.fullmatch(
                r"/jobs/[A-Za-z0-9-]+/(?:messages|latest/[^/]+)", path)
            read_path = path + "?issue=" + issue if inbox_query else path
            body = actor.call(method,read_path,request.get("body"))
            if scoped and method == "GET":
                if path.startswith("/invocations/"):
                    permitted = (body.get("tool") in ("flow.status.v1", "flow.status.compact.v1")
                                 and (body.get("result") or {}).get("id") == issue)
                elif path.startswith("/occurrences/"):
                    permitted = body.get("issue") == issue
                elif isinstance(body, list):
                    matches = []
                    for page in range(10):
                        matches.extend(message for message in body
                                       if message.get("body", {}).get("issue") == issue)
                        if len(body) < 100:
                            break
                        if page == 9:
                            raise ValueError("the disposable inbox exceeds the fixture read scope")
                        separator = "&" if inbox_query else "?"
                        body = actor.call("GET", read_path+separator+"after="+str(int(body[-1]["position"])))
                    body, permitted = matches, True
                else:
                    permitted = isinstance(body, dict) and body.get("body", {}).get("issue") == issue
                if not permitted:
                    return {"status":403,"body":"outside fixture case"}
            return {"status":200,"body":body}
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
            if self.restart_service is not None:
                pid = self.restart_service.pid()
                if pid:
                    process = self.restart_service.process(pid)
                    if process:
                        return str(pid)+"-"+str(process["started"])
                return None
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
            if self.restart_service is not None:
                self.restart_service.restart()
            else:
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
        if ("configuration_sha256" in enrollment and checked_fixture_policy(self.policy,
                None if "nested_profile_sha256" in enrollment else []) != self.policy):
            raise ValueError("fixture configuration changed after readiness")
        if self.requirements is not None and request["action"] == "owner-notice":
            concrete = {"operation":"fixture", "action":"owner-notice", "kind":request["arguments"].get("kind")}
            check_fixture_readiness(self.policy, [concrete])
        from scenario_flow import Fixture
        policy = json.loads(Path(enrollment["configuration"]).read_text())
        if policy["core"] != self.api.url or policy["hub"] != self.policy["hub"]:
            raise ValueError("fixture belongs to a different disposable hub")
        fixture = Fixture(policy,{**self.binding,"request_id":ident,"arguments":request["arguments"],
                                  "combined_recipe":self.binding["recipe"], "step":request["id"], "operation":request["action"]})
        actions = {"start-flow":fixture.start,"flow-stage":fixture.stage,
                   "continue-owner":fixture.continue_owner,"owner-notice":fixture.notice}
        if request["action"] == "batch-status":
            fields, receipts = fixture.batch_status(self.api)
        else:
            fields, receipts = actions[request["action"]]()
        return {"fields":fields,"receipts":receipts}


def guest_result(result):
    for key, error in (("retry_read", RetryableRead), ("uncertain_write", UncertainWrite), ("pending", TimeoutError)):
        if key in result:
            raise error(result[key])
    return result["result"]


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


def run(source, binding, assertions, *, execute, retain, directory, utility=None, output_fields=None, capabilities=None):
    """The program sees a private protocol, never the target token or host filesystem."""
    directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=directory) as files:
        entry = Path(files)/"recipe.py"
        entry.write_text(source, encoding="utf-8")
        args = ["/usr/bin/bwrap","--unshare-user","--unshare-all","--disable-userns",
                "--die-with-parent","--new-session","--clearenv","--cap-drop","ALL",
                "--ro-bind","/usr","/usr","--symlink","usr/lib","/lib","--symlink","usr/lib64","/lib64",
                "--ro-bind",entry,"/recipe.py",
                "--dir","/ascin_helpers","--ro-bind",Path(__file__).with_name("evidence_verification.py"),
                "/ascin_helpers/evidence_verification.py",
                "--size",str(16 << 20),"--tmpfs","/tmp",
                "--chdir","/","--","/usr/bin/python3","-ISBu","-c",
                "import runpy,sys; sys.path.insert(0,'/ascin_helpers'); "
                "sys.argv=['/recipe.py']; runpy.run_path('/recipe.py',run_name='__main__')"]
        with tempfile.TemporaryFile() as errors, subprocess.Popen(
                args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                preexec_fn=limits) as process:
            try:
                return exchange(process, binding, assertions, execute, retain, directory, utility, output_fields, capabilities)
            finally:
                if process.poll() is None:
                    process.kill()


def exchange(process, binding, assertions, execute, retain, directory, utility=None, output_fields=None, capabilities=None):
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

    start = {"binding":binding, "assertions":assertions}
    if capabilities is not None:
        start["capabilities"] = capabilities
    reply(start)
    for _ in range(MAX_OPERATIONS+1):
        request = message()
        if not isinstance(request, dict):
            raise ValueError("disposable recipe messages must be objects")
        if output_fields is not None and set(request) == {"fields"}:
            fields = request["fields"]
            if (not isinstance(fields, dict) or set(fields) != set(output_fields)
                    or not all(scalar(value) for value in fields.values()) or not completed):
                raise ValueError("registered test tool needs scalar outputs and actual operation evidence")
            process.stdin.close()
            if process.wait(timeout=max(1, deadline-time.monotonic())):
                raise ValueError("registered test tool failed")
            return {"fields":fields, "receipts":list(completed.values())}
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
                raw_write = request.get("operation") == "request" and request.get("method") != "GET"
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
        # Keep full operation evidence in the durable receipt. A caller consumes
        # the tool's scalar fields and stable evidence IDs, avoiding a second
        # copy of every observed body in the sandbox protocol.
        if request.get("operation") == "utility" and isinstance(result, dict) and "receipts" in result:
            reply({**result, "receipts":[{"id":receipt["id"]} for receipt in result["receipts"]]})
        else:
            reply(result)
    raise ValueError("disposable test program exceeded its operation limit")
