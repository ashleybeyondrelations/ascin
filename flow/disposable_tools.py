"""Run signed, reviewed test tools against their own isolated disposable Core."""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import tempfile
import subprocess
from urllib.error import HTTPError, URLError

from ascin_flow import Client, digest
from installed_checks import program_requirements, scalar


def git_blob(repository, commit, path, limit):
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        raise ValueError("test tool requires an exact registered commit")
    spec = commit + ":" + path
    size = int(subprocess.check_output(["git", "-C", str(repository), "cat-file", "-s", spec]))
    if not 0 < size <= limit:
        raise ValueError("registered test tool exceeds its source bound")
    return subprocess.check_output(["git", "-C", str(repository), "cat-file", "blob", spec])


def route_pattern(route):
    # A named resource can be created during a test. No arbitrary regular expressions.
    if not isinstance(route, str) or not re.fullmatch(r"/(?:[A-Za-z0-9_.-]+|\{id\})(?:/(?:[A-Za-z0-9_.-]+|\{id\}))*", route):
        raise ValueError("test tool routes require absolute API paths with optional {id} segments")
    return re.escape(route).replace(re.escape("{id}"), r"[A-Za-z0-9_.-]{1,96}")


def declarations(requirements):
    program_requirements(requirements)
    identities = {"operator"}
    for item in requirements:
        if item["operation"] == "identity":
            if item["name"] == "operator" or item["name"] in identities:
                raise ValueError("test tool identities must be distinct")
            identities.add(item["name"])
    for item in requirements:
        if item["operation"] == "request":
            if item["identity"] not in identities or "route" not in item:
                raise ValueError("test tool requests need a declared identity and route")
            route_pattern(item["route"])
        elif item["operation"] not in ("identity", "restart"):
            raise ValueError("test tools use API requests, identities and restart operations")
    return requirements


def load(repository, tool, entry):
    """The selected signed revision pins the entire independently reviewed directory."""
    commit = entry["implementation"]["commit"]
    manifest_path = f"utilities/{tool}/definition.json"
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        raise ValueError("test tool requires an exact registered commit")
    exists = subprocess.run(["git", "-C", str(repository), "cat-file", "-e", commit+":"+manifest_path],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if exists.returncode:
        return entry  # Earlier registered computational tools need no disposable manifest.
    manifest = json.loads(git_blob(repository, commit, manifest_path, 16384))
    spec = manifest.get("disposable")
    if spec is None:
        return entry
    if not isinstance(spec, dict) or set(spec) != {"entry", "requirements"} or spec["entry"] != f"utilities/{tool}/program.py":
        raise ValueError("registered disposable tool must name its own program and requirements")
    requirements = declarations(spec["requirements"])
    source = git_blob(repository, commit, spec["entry"], 65536)
    return {**entry, "disposable":{**spec, "requirements":requirements,
                                   "sha256":hashlib.sha256(source).hexdigest()}}


def source(repository, entry):
    spec = entry["disposable"]
    raw = git_blob(repository, entry["implementation"]["commit"], spec["entry"], 65536)
    if hashlib.sha256(raw).hexdigest() != spec["sha256"]:
        raise ValueError("registered disposable tool source differs from its reviewed pin")
    return raw.decode()


class Broker:
    """Credentialed API transport exists only inside the bound disposable guest."""
    def __init__(self, api, host, binding, requirements, restart):
        self.api, self.host, self.binding = api, Path(host), binding
        self.requirements = declarations(requirements)
        self.restart = restart
        self.directory = self.host / "test-tool-identities" / digest(binding)

    def execute(self, ident, request):
        if request.get("operation") == "restart" and request == {"id":request.get("id"), "operation":"restart"}:
            if {"operation":"restart"} not in self.requirements:
                raise ValueError("test tool restart was not reviewed")
            return self.restart(ident)
        if request.get("operation") == "identity":
            declaration = {key:value for key,value in request.items() if key != "id"}
            if set(request) != {"id", "operation", "name", "receiver", "role"} or declaration not in self.requirements:
                raise ValueError("test tool identity was not reviewed")
            self.directory.mkdir(parents=True, mode=0o700, exist_ok=True)
            path = self.directory / digest(request["name"])
            if not path.exists():
                with tempfile.TemporaryDirectory(dir=self.directory) as temporary:
                    staged = Path(temporary) / "credential"
                    staged.write_text(secrets.token_hex(32))
                    staged.chmod(0o600)
                    try:
                        os.link(staged, path)
                    except FileExistsError:
                        pass
            token = path.read_text()
            if not re.fullmatch(r"[a-f0-9]{64}", token):
                raise ValueError("temporary test identity needs credential reconciliation")
            participant = "test-" + digest([self.binding, request["name"]])[:40]
            self.api.call("PUT", "/participants/" + participant, {
                "receiver":request["receiver"], "role":request["role"],
                "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
            return {"participant":participant}
        if (request.get("operation") != "request" or set(request) - {"id", "operation", "identity", "method", "path", "body"}
                or not all(isinstance(request.get(key), str) for key in ("identity", "method", "path"))):
            raise ValueError("invalid registered test tool operation")
        allowed = any(item["operation"] == "request" and item["identity"] == request["identity"]
                      and item["method"] == request["method"] and re.fullmatch(route_pattern(item["route"]), request["path"])
                      for item in self.requirements)
        if not allowed or request["method"] in ("GET", "DELETE") and "body" in request:
            raise ValueError("test tool operation is outside its reviewed API scope")
        actor = self.api
        if request["identity"] != "operator":
            path = self.directory / digest(request["identity"])
            actor = Client(self.api.url, path.read_text())
        try:
            return {"status":200, "body":actor.call(request["method"], request["path"], request.get("body"))}
        except HTTPError as error:
            if error.code == 503:
                self.unavailable(request, error)
            return {"status":error.code, "body":error.read(4096).decode(errors="replace")}
        except (URLError, ConnectionError, TimeoutError) as error:
            self.unavailable(request, error)

    @staticmethod
    def unavailable(request, error):
        from acceptance_program import RetryableRead, UncertainWrite
        if request["method"] == "GET":
            raise RetryableRead("The registered test tool read did not settle.") from error
        raise UncertainWrite("The registered test tool write requires reconciliation.") from error


def execute(repository, registry, catalog, binding, ident, request, *, run, execute_operation, retain, directory):
    tool = request["tool"]
    selected = registry.call("GET", "/resolve/batch-utilities").get(tool)
    entry = catalog[tool]
    if selected is None or selected["implementation"] != entry["implementation"]:
        raise ValueError("registered test tool activation changed after review")
    arguments = request["arguments"]
    if (not isinstance(arguments, dict) or not set(entry["required"]) <= arguments.keys() <= set(entry["inputs"])
            or not all(scalar(value) for value in arguments.values())):
        raise ValueError("registered test tool inputs differ from its contract")
    tool_binding = {**binding, "tool":entry["implementation"], "call":ident, "arguments":arguments}
    result = run(source(repository, entry), tool_binding, [], execute=execute_operation,
                 retain=retain, directory=directory, output_fields=entry["fields"])
    return {**result, "utility":entry["implementation"], "observations":[]}
