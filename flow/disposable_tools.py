"""Run signed, reviewed test tools against their own isolated disposable Core."""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import tempfile
import subprocess
from urllib.error import HTTPError, URLError

from ascin_flow import Client, digest
from installed_checks import program_requirements, scalar


LOG_PAGE_BYTES = 4096
LOG_SCAN_BYTES = 65536
LOG_RECORD_BYTES = 32768
LOG_FILTERS = ("event", "role", "assignment")


def log_read_limits():
    from acceptance_program import MAX_OPERATIONS
    return {"output_bytes": LOG_PAGE_BYTES, "scan_bytes": LOG_SCAN_BYTES,
            "record_bytes": LOG_RECORD_BYTES, "operations_per_program": MAX_OPERATIONS,
            "roots": ["project", "launcher"], "filters": list(LOG_FILTERS), "cursor_version": 2}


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
        elif item["operation"] == "diagnostics":
            if item["name"] not in ("mediator_decision_logging", "shared_test_tool_opportunities"):
                raise ValueError("test tools may opt in only registered guest diagnostics")
        elif item["operation"] == "log":
            if "root" in item and (item["root"] not in ("project", "launcher")
                    or not re.fullmatch(r"[a-z][a-z0-9-]{0,79}",item["name"])):
                raise ValueError("project logs require an enrolled root and safe JSONL basename")
            if not re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", item["name"]):
                raise ValueError("test tool logs require registered names")
        elif item["operation"] not in ("identity", "restart", "rehearsal"):
            raise ValueError("test tools use API requests, identities and restart operations")
    return requirements


def load(repository, tool, entry):
    """The selected signed revision pins the entire independently reviewed directory."""
    commit = entry["implementation"]["commit"]
    source_entry = entry.get("entry", f"utilities/{tool}/entry.py")
    if not isinstance(source_entry, str) or not re.fullmatch(
            r"utilities/utility\.[a-z][a-z0-9.-]*\.v[0-9]+/entry\.py", source_entry):
        raise ValueError("test tool entry must belong to an approved utility directory")
    directory = source_entry.removesuffix("entry.py")
    manifest_path = directory+"definition.json"
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        raise ValueError("test tool requires an exact registered commit")
    exists = subprocess.run(["git", "-C", str(repository), "cat-file", "-e", commit+":"+manifest_path],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if exists.returncode:
        return entry  # Earlier registered computational tools need no disposable manifest.
    manifest = json.loads(git_blob(repository, commit, manifest_path, 16384))
    if manifest["definition"]["id"] != tool or manifest["definition"]["entry"] != source_entry:
        raise ValueError("test tool manifest differs from the enrolled identity or entry")
    spec = manifest.get("disposable")
    if spec is None:
        return entry
    if not isinstance(spec, dict) or set(spec) != {"entry", "requirements"} or spec["entry"] != directory+"program.py":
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
    def __init__(self, api, host, binding, requirements, restart, logs=None, diagnostics=None):
        self.api, self.host, self.binding = api, Path(host), binding
        self.requirements = declarations(requirements)
        self.restart = restart
        self.logs = logs or {}
        self.diagnostics = diagnostics
        self.directory = self.host / "test-tool-identities" / digest(binding)

    def read_log(self, request):
        declaration = {"operation":"log", "name":request.get("name")}
        key = request.get("name")
        if "root" in request:
            declaration["root"] = request["root"]
            key = (request["root"],request.get("name"))
        if (set(request) - {"id", "operation", "name", "offset", "limit", "cursor", "filters", "root"}
                or not {"id", "operation", "name", "offset", "limit"} <= set(request)
                or declaration not in self.requirements
                or key not in self.logs
                or type(request.get("offset")) is not int or not 0 <= request["offset"] <= 2**63-4097
                or type(request.get("limit")) is not int or not 1 <= request["limit"] <= LOG_PAGE_BYTES):
            raise ValueError("test tool log read is outside its reviewed scope")
        root, relative = self.logs[key]
        root = Path(root)
        if not root.is_absolute() or root.resolve(strict=True) != root:
            raise ValueError("registered project log root must be a real guest directory")
        if not isinstance(relative, str) or not relative or relative.startswith("/") or any(
                part in ("", ".", "..") for part in relative.split("/")):
            raise ValueError("registered project log must be guest relative")
        # Descriptor-relative opens prevent symlink and concurrent rename escapes.
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            parts = relative.split("/")
            for index, part in enumerate(parts):
                flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
                if index < len(parts)-1:
                    flags |= os.O_DIRECTORY
                child = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = child
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("registered project log must be a regular guest file with one link")
            offset = request["offset"]
            filters = request.get("filters", {})
            if (not isinstance(filters, dict) or set(filters).difference(LOG_FILTERS)
                    or any(not isinstance(v,str) or not 1 <= len(v.encode()) <= 256 for v in filters.values())):
                raise ValueError("log filters require exact event, role or assignment metadata")
            cursor = request.get("cursor")
            position = 0
            prefix_bytes = min(info.st_size, 256)
            prefix_hash = hashlib.sha256(os.pread(fd,prefix_bytes,0)).hexdigest()
            if cursor is not None:
                fields = {"version","offset","position","identity","size","prefix_bytes","prefix_sha256","filters","record_sha256"}
                if (not isinstance(cursor,dict) or set(cursor) != fields or cursor["version"] != 2
                        or cursor["offset"] != offset or type(cursor["position"]) is not int
                        or not 0 <= cursor["position"] <= LOG_RECORD_BYTES or cursor["filters"] != filters
                        or type(cursor["size"]) is not int or not 0 <= cursor["size"] <= info.st_size
                        or type(cursor["prefix_bytes"]) is not int or not 0 <= cursor["prefix_bytes"] <= min(256,cursor["size"])):
                    raise ValueError("invalid or changed project log cursor")
                if (cursor["identity"] != [info.st_dev,info.st_ino]
                        or hashlib.sha256(os.pread(fd,cursor["prefix_bytes"],0)).hexdigest() != cursor["prefix_sha256"]):
                    raise ValueError("project log rotated or changed; restart the read at offset zero")
                position = cursor["position"]
            if offset and os.pread(fd,1,offset-1) != b"\n":
                raise ValueError("log offset must start a record; continue with next_cursor")
            if offset > info.st_size:
                raise ValueError("project log shrank; restart the read at offset zero")
            chunk = os.pread(fd, LOG_SCAN_BYTES, offset)
            output = bytearray()
            consumed = 0
            invalid = False
            partial = False
            record_sha256 = None
            for line in chunk.splitlines(keepends=True):
                if not line.endswith(b"\n"):
                    if len(line) > LOG_RECORD_BYTES:
                        raise ValueError(f"project log line exceeds {LOG_RECORD_BYTES} bytes; read is inconclusive")
                    break
                if len(line) > LOG_RECORD_BYTES:
                    raise ValueError(f"project log line exceeds {LOG_RECORD_BYTES} bytes; read is inconclusive")
                if position and (cursor is None or cursor["record_sha256"] != hashlib.sha256(line).hexdigest()):
                    raise ValueError("project log record changed; restart the read at offset zero")
                try:
                    record = json.loads(line)
                except (ValueError, UnicodeError):
                    invalid = True
                    consumed += len(line)
                    position = 0
                    continue
                matching = (isinstance(record,dict)
                    and record.get("issue",record.get("case")) == self.binding["issue"]
                    and record.get("batch") in (None,"",self.binding["batch"])
                    and all(record.get(key) == value for key,value in filters.items()))
                if not matching:
                    consumed += len(line)
                    position = 0
                    continue
                if position > len(line):
                    raise ValueError("project log cursor exceeds its record")
                raw = line[position:position+request["limit"]-len(output)]
                # Return valid UTF-8 at every page boundary, preserving every byte.
                try:
                    raw.decode("utf-8")
                except UnicodeDecodeError as error:
                    if error.reason != "unexpected end of data":
                        raise ValueError("project log cursor splits UTF-8") from error
                    raw = raw[:error.start]
                if not raw and position < len(line) and output:
                    partial = bool(position)
                    record_sha256 = hashlib.sha256(line).hexdigest() if partial else None
                    break
                if not raw and position < len(line):
                    raise ValueError("log page limit must fit the next UTF-8 character (up to 4 bytes)")
                output.extend(raw)
                position += len(raw)
                if position < len(line):
                    partial = True
                    record_sha256 = hashlib.sha256(line).hexdigest()
                    break
                consumed += len(line)
                position = 0
                if len(output) == request["limit"]:
                    break
            next_offset = offset+consumed
            next_cursor = {"version":2,"offset":next_offset,"position":position,
                "identity":[info.st_dev,info.st_ino],"size":info.st_size,
                "prefix_bytes":prefix_bytes,"prefix_sha256":prefix_hash,"filters":filters,"record_sha256":record_sha256}
            return {"name":request["name"],"root":request.get("root", "registered-alias"),"offset":offset,"next_offset":next_offset,
                    "next_cursor":next_cursor,"bytes":len(output),"text":output.decode("utf-8"),
                    "truncated":False,"record_continues":partial,"oversized_lines":False,
                    "invalid_lines":invalid,"eof":next_offset == info.st_size and not position,
                    "snapshot_size":info.st_size,"file_identity":[info.st_dev,info.st_ino],
                    "limits":log_read_limits(),
                    "binding":{key:self.binding[key] for key in ("issue", "batch", "hub", "target", "recipe")}}

        finally:
            os.close(fd)

    def execute(self, ident, request):
        if request.get("operation") == "diagnostics":
            if (set(request) != {"id", "operation", "name"} or self.diagnostics is None
                    or {"operation":"diagnostics", "name":request.get("name")} not in self.requirements):
                raise ValueError("guest diagnostic opt-in was not reviewed")
            return self.diagnostics(request["name"])
        if request.get("operation") == "log":
            return self.read_log(request)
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
    reads_logs = any(item["operation"] == "log" for item in entry["disposable"]["requirements"])
    hints = {"log_read":log_read_limits()} if reads_logs else None
    result = run(source(repository, entry), tool_binding, [], execute=execute_operation,
                 retain=retain, directory=directory, output_fields=entry["fields"], capabilities=hints)
    return {**result, "utility":entry["implementation"], "observations":[]}
