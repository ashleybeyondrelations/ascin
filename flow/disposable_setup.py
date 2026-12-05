"""Install a reusable callback fixture on an enrolled disposable host."""
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile
import time
from urllib.error import HTTPError

from ascin_flow import Client, digest
import callback_inbox as inbox
import originating_thread as thread
from runtime_install import atomic_record, read
from native_batch import write_once

HERE = Path(__file__).resolve().parent
OWNER = "disposable-callback-owner"
JOB = "disposable-callback-fixture"

ACTIONS = {
    "start-flow": (["brief"], ["issue", "started"], ["flow.start.v1"]),
    "flow-stage": (["stage", "outcome", "awaiting-owner"], ["report", "gate", "reached"],
                   ["flow.status.v1", "flow.status.compact.v1", "case.report.v1"]),
    "continue-owner": (["gate"], ["continued", "gate"], ["flow.status.v1", "flow.status.compact.v1", "case.report.v1"]),
    "owner-notice": (["kind", "reference"], ["delivered", "notice"], [inbox.SCOPE_TOOL, inbox.ACCEPTANCE_TOOL]),
}


def host_config(url, config, admin):
    host = Path(config["host"]).resolve(strict=True)
    identity = read(host/"host.json")
    hub = admin.call("GET", "/hub")
    if (url.rstrip("/") != "http://127.0.0.1:"+str(identity["port"])
            or hub["hub"] != config["hub"] or hub["draining"]):
        raise ValueError("callback setup requires the exact enrolled disposable hub")
    journal = host/"journal.json"
    if journal.is_file():
        selection = read(journal)
        if (selection["pending"] or selection["hub_id"] != identity["hub_id"]
                or selection["selected"]["release_id"] != hub["release"]
                or selection["selected"]["generation"] != hub["generation"]):
            raise ValueError("the disposable hub is serving a different launcher selection")
    return host, identity["hub_id"]


def signing_keys(folder):
    private, public = folder/"signing.pem", folder/"signing.pub"
    if not private.exists():
        with tempfile.TemporaryDirectory(dir=folder) as work:
            temporary = Path(work)/"key"
            subprocess.run(["openssl", "genpkey", "-algorithm", "EC", "-pkeyopt",
                            "ec_paramgen_curve:P-256", "-out", temporary], check=True, timeout=5)
            try:
                os.link(temporary, private)
            except FileExistsError:
                pass
    key = subprocess.check_output(["openssl", "pkey", "-in", private, "-pubout"], timeout=5)
    if not public.exists():
        with tempfile.TemporaryDirectory(dir=folder) as work:
            staged = Path(work)/"public"
            staged.write_bytes(key)
            try:
                os.link(staged, public)
            except FileExistsError:
                pass
    if public.read_bytes() != key:
        raise ValueError("the disposable callback signing key has changed")
    return private, public


def start_inbox(folder, *, in_container=False):
    """Start the same disposable receiver on subsequent installer runs."""
    if in_container:
        from container_service import ContainerService
        service = ContainerService(folder/"service", "ascin-disposable-inbox",
                                  ["/usr/bin/python3","-B",HERE/"callback_inbox.py",folder/"inbox.json"])
        service.start()
        return
    unit = "ascin-disposable-inbox-" + digest(str(folder))[:16] + ".service"
    def unit_arg(path):
        return json.dumps(str(path).replace("%", "%%").replace("$", "$$"), ensure_ascii=False)
    command = " ".join(unit_arg(path) for path in (
        "/usr/bin/python3", HERE/"callback_inbox.py", folder/"inbox.json"))
    content = ("[Unit]\nDescription=Ascin disposable callback inbox\n\n"
               "[Service]\nUMask=0077\nExecStart="+command+"\nRestart=on-failure\nRestartSec=2\n\n"
               "[Install]\nWantedBy=default.target\n")
    manager = Path(os.environ.get("XDG_CONFIG_HOME", Path.home()/".config"))/"systemd/user"
    manager.mkdir(parents=True, exist_ok=True)
    unit_file = manager/unit
    changed = not unit_file.exists() or unit_file.read_text() != content
    if changed:
        with tempfile.TemporaryDirectory(dir=manager) as work:
            staged = Path(work)/unit
            staged.write_text(content)
            staged.replace(unit_file)
        subprocess.run(["systemctl", "--user", "daemon-reload"], check=True, timeout=15)
        subprocess.run(["systemctl", "--user", "enable", unit], check=True, timeout=30)
    subprocess.run(["systemctl", "--user", "restart" if changed else "start", unit], check=True, timeout=30)


def install(url, keys, config, *, credential, admin, enrollment):
    """Enroll the inbox and fixture with bootstrap authority."""
    os.umask(0o077)
    host, host_hub = host_config(url, config, admin)
    answer = config["answer"]
    if not isinstance(answer, str) or not answer.strip() or len(answer.encode()) > 4096:
        raise ValueError("configure a bounded answer for the disposable fixture owner")
    folder = host/"flow"/thread.DISPOSABLE_SETUP
    folder.mkdir(parents=True, mode=0o700, exist_ok=True)
    if folder.stat().st_mode & 0o077:
        raise ValueError("disposable callback state must be private")
    keys = keys.resolve()
    keys.mkdir(mode=0o700, parents=True, exist_ok=True)
    inbox_token = credential(keys, inbox.RECEIVER)
    owner_token = credential(keys, OWNER)
    destination = "disposable-" + digest(config["hub"])[:24]
    binding = {"app_user":OWNER, "thread":destination, "host":config["hub"], "owner":OWNER}
    thread.signed_bytes({**binding, "job":JOB, "issue":"installer-check"})
    private, public = signing_keys(folder)
    write_once(folder/"inbox.json", {"core":url.rstrip("/"), "public_key":str(public),
               "binding":binding, "fixture_job":JOB, "credential_file":str(keys/inbox.RECEIVER)})
    enrollment(hashlib.sha256(inbox_token.encode()).hexdigest())
    admin.call("PUT", "/participants/"+OWNER, {"receiver":"flow", "role":"monitor.v1",
               "token_sha256":hashlib.sha256(owner_token.encode()).hexdigest()})
    owner = Client(url, owner_token)
    owner.call("PUT", "/jobs/"+JOB, {"job_type":"ascin.monitor.v1", "receiver":"flow"})
    for verb in ("start", "status"):
        tool = "flow."+verb+".v1"
        admin.call("PUT", "/grants/disposable-callback-"+verb, {"recipient":OWNER, "job":JOB, "tool":tool})
    admin.call("PUT", "/grants/disposable-callback-compact-status", {
        "recipient":OWNER, "job":JOB, "tool":"flow.status.compact.v1"})

    if config.get("container", False) and not Path("/run/.containerenv").is_file():
        raise ValueError("container callback setup requires the isolated Podman runtime")
    start_inbox(folder,in_container=config.get("container", False))
    receiver = Client(url.rstrip("/")+"/receivers/"+inbox.RECEIVER, inbox_token)
    deadline = time.monotonic()+30
    while True:
        registered = next(entry for entry in receiver.call("GET", "/connectors") if entry["revision"] == 1)
        if registered["revoked"] or registered["serving"] not in (None, 1):
            raise ValueError("an incompatible inbox revision is already enrolled on disposable")
        if registered["connected"] and registered["reported_site"] == inbox.SITE:
            try:
                admin.call("PUT", f"/connectors/{inbox.RECEIVER}/1/select", {"expected_serving":registered["serving"]})
            except HTTPError as error:
                if error.code != 409:
                    raise
            else:
                break
        if time.monotonic() >= deadline:
            raise TimeoutError("the disposable callback inbox did not become healthy")
        time.sleep(.5)

    state = folder/"cases"
    state.mkdir(mode=0o700, exist_ok=True)
    fixture = {"core":url.rstrip("/"), "hub":config["hub"], "fixture_job":JOB,
               "credential_file":str(keys/OWNER),
               "state":str(state), "originating_thread":{**binding,"private_key":str(private)},
               "answer":answer, "notices": {
                   "scope":notice(keys, inbox.SCOPE_SENDER, inbox.SCOPE_JOB, thread.TOPIC, inbox.SCOPE_TOOL,
                                  inbox.SCOPE_SUBSCRIPTION, "gate"),
                   "acceptance":notice(keys, inbox.ACCEPTANCE_SENDER, inbox.ACCEPTANCE_JOB,
                                       thread.ACCEPTANCE_TOPIC, inbox.ACCEPTANCE_TOOL,
                                       inbox.ACCEPTANCE_SUBSCRIPTION, "report"),
               }}
    if nested := config.get("nested_flow"):
        from nested_fixture import NestedFixture
        nested = NestedFixture(nested)
        if nested.core != url.rstrip("/") or nested.profile["hub"] != config["hub"]:
            raise ValueError("nested Flow belongs to a different fixture hub")
        nested.reconcile(admin)
        fixture["nested_flow"] = str(Path(config["nested_flow"]).resolve(strict=True))
    atomic_record(folder/"fixture.json", fixture)
    actions = {name: {"program":str(HERE/"scenario_flow.py"), "config":str(folder/"fixture.json"),
                      "inputs":inputs,"fields":fields,"receipt_tools":tools}
               for name,(inputs,fields,tools) in ACTIONS.items()}
    capabilities = {"hub":config["hub"], "host_hub":host_hub, "batch_scenario_actions":actions}
    # Retain an explicitly enrolled behavioral probe across release reconciliation.
    # Its invocations include the runtime binding, never a cached generation.
    verification = config.get("verification")
    if verification is None and (folder/"verification.json").is_file():
        verification = read(folder/"verification.json")
    if verification:
        verifier = {**{key:fixture[key] for key in ("core", "fixture_job", "credential_file")},
                    "brief":verification["brief"], "expected":verification["expected"]}
        if runtime := verification.get("runtime"):
            verifier["runtime"] = runtime
        atomic_record(folder/"verification.json", verifier)
        capabilities["runtime_verifier"] = {
            "verification_program":str(HERE/"runtime_probe.py"),
            "verification_config":str(folder/"verification.json"),
        }
    write_once(folder/"flow.json", {"core":url.rstrip("/"), "hub":config["hub"], "public_key":str(public),
                                    "scope_job":inbox.SCOPE_JOB, "credential_file":str(keys/inbox.SCOPE_SENDER),
                                    "acceptance_job":inbox.ACCEPTANCE_JOB,
                                    "acceptance_credential_file":str(keys/inbox.ACCEPTANCE_SENDER)})
    atomic_record(folder/"capabilities.json", capabilities)
    other = "disposable-test-other"
    other_token = credential(keys, other)
    admin.call("PUT","/participants/"+other,{"receiver":"flow","role":"monitor.v1",
               "token_sha256":hashlib.sha256(other_token.encode()).hexdigest()})
    atomic_record(folder/"programs.json", program_policy(keys, config["hub"], folder, other))
    return folder


def program_policy(keys, hub, folder, other="disposable-test-other"):
    gate_routes = [{"name":"read-gate","method":"GET","path":"/occurrences/[A-Za-z0-9-]+", "fixture_case":True},
                   {"name":"continue-gate","method":"PUT","path":"/occurrences/[A-Za-z0-9-]+/continue", "fixture_case":True},
                   {"name":"fixture-status-receipt", "method":"GET",
                    "path":"/invocations/scenario-(?:status|detail)-[a-f0-9]{40}", "fixture_case":True}]
    notice_routes = [{"name":name,"method":"GET","fixture_case":True,"path":"/jobs/"+job+"/messages(?:/[A-Za-z0-9-]+)?"}
                     for name, job in (("scope-inbox",inbox.SCOPE_JOB),("acceptance-inbox",inbox.ACCEPTANCE_JOB))]
    notice_routes += [{"name":name+"-latest", "method":"GET", "fixture_case":True,
                       "path":"/jobs/"+job+"/latest/"+re.escape(topic)}
                      for name,job,topic in (("scope-inbox",inbox.SCOPE_JOB,thread.TOPIC),
                                             ("acceptance-inbox",inbox.ACCEPTANCE_JOB,thread.ACCEPTANCE_TOPIC))]
    return {"hub":hub,"restart":True,
        "identities":{"owner":{"credential_file":str(keys/OWNER),"routes":gate_routes},
                      "other":{"credential_file":str(keys/other),"routes":gate_routes+notice_routes},
                      "scope":{"credential_file":str(keys/inbox.SCOPE_SENDER),"routes":[
                          {**route, **({"readiness":{"inbox":"scope"}} if route["name"] in ("scope-inbox","scope-inbox-latest") else {})}
                          for route in notice_routes]},
                      "acceptance":{"credential_file":str(keys/inbox.ACCEPTANCE_SENDER),"routes":[
                          {**route, **({"readiness":{"inbox":"acceptance"}} if route["name"] in ("acceptance-inbox","acceptance-inbox-latest") else {})}
                          for route in notice_routes]}},
        "fixture":{"configuration":str(folder/"fixture.json"),"actions":list(ACTIONS)}}


def notice(keys, sender, job, topic, tool, subscription, field):
    return {"transport":"inbox", "sender":sender, "job":job, "topic":topic, "tool":tool,
            "credential_file":str(keys/sender),
            "subscription":subscription, "reference_field":field}
