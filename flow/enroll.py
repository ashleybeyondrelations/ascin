#!/usr/bin/env python3
"""Enroll the Ascin maintenance workflow in a Core hub. Run with bootstrap authority."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import re
import time
from urllib.error import HTTPError

from ascin_flow import Client, MIGRATION_MEDIATOR, PROGRAM_ACCEPTOR, batch_definitions, batch_route, encode
import originating_thread as thread
import provisioner_wake as provisioner

HERE=Path(__file__).resolve().parent
RECEIVER="ascin.coordination"
ROLES={
    "Scoper":("luna-6-high.v1",["source.read.v1"]),
    "Tester":("sol-6.1-medium.v1",["source.read.v1","artifact.put.v1","case.check.v1"]),
    "Coder":("sol-6.2-high.v1",["source.read.v1","artifact.read.v1","artifact.put.v1","case.check.v1","scratch.write.v1","scratch.read.v1"]),
    "Reviewer":("terra-6.1-high.v1",["source.read.v1","artifact.read.v1","artifact.put.v1","case.check.v1"]),
    "Implementer":("sol-6.1-medium.v1",["receipt.inspect.v1","source.read.v1"]),
    "Acceptor":("terra-6.1-high.v1",["source.read.v1","receipt.inspect.v1","artifact.read.v1"]),
    "Mediator":("astra-6.2-medium.v1",["receipt.inspect.v1","source.read.v1"]),
    "Deployer":("luna-6-high.v1",["receipt.inspect.v1"])
}


NATIVE_OPERATIONS = {
    "deploy": {"publication": "object", "publication_receipt": "string"},
    "observe": {"deployment_receipt": "string"},
    "release-disposable": {"deployment":"string", "acceptance":"string"},
    "release-failed-disposable": {"failure":"string", "reconciliation":"string"},
    "prepare-disposable-utility": {"deployment":"string", "acceptance":"string"},
    "inspect-migration": {"publication_receipt":"string"},
    "rehearse-migration": {"publication_receipt":"string","inspection":"string","migrator_report":"string"},
}
RUNTIME_OPERATION = {"batch":"string","side":"string","selection":"object","component":"object"}
DISPOSABLE_BATCH_OPERATIONS = {
    "batch-runtime": RUNTIME_OPERATION,
    "batch-compose": {"batch":"string","main":"string","previous":"object","membership_sha256":"string","members":"array"},
    "batch-compose.v2": {"batch":"string","main":"string","previous":"object","membership_sha256":"string",
                         "members":"array","repairs":"array"},
    "batch-migration-source": {"batch":"string", "source":"string"},
    "batch-baselines": {"batch": "string", "source": "string"},
    "batch-readiness": {"batch": "string", "source": "string", "membership_sha256": "string", "members": "array"},
    "batch-prepare": {"batch": "string", "source": "string", "membership_sha256": "string", "members": "array"},
    "batch-test-program": {"batch":"string","member":"string","verification":"string","recipe":"object"},
    "batch-verify": {"batch": "string", "source": "string", "deployment": "string",
                     "artifact_sha256": "string", "membership_sha256": "string", "members": "array"},
}
PRODUCTION_BATCH_OPERATIONS = {
    "batch-runtime": RUNTIME_OPERATION,
    "batch-generation": {"batch": "string", "phase": "string"},
    "batch-publish": {"batch":"string", "source":"string", "expected_main":"string",
                      "artifact_sha256":"string", "disposable_verification":"string", "release":"object",
                      "combined_acceptance":"string"},
    "batch-promote": {"batch": "string", "source": "string", "expected_generation": "integer",
                      "previous": "object", "artifact_sha256": "string", "disposable_verification": "string"},
    "batch-clean": {"batch":"string","artifact_sha256":"string","source":"string"},
    "batch-recover": {"batch": "string", "previous": "object", "promotion": "string", "artifact_sha256": "string"},
}


def enroll_native_delivery(url, keys, receiver, production_receiver=None, *, admin=None):
    """Enroll disposable delivery and, when requested, a separate production batch target."""
    if production_receiver and production_receiver == receiver:
        raise ValueError("Disposable and production receivers must be separate")
    admin = admin or Client(url, os.environ["ASCIN_TOKEN"])

    def delivery_target(name, target, job, operations):
        token = credential(keys, name)
        admin.call("PUT", "/participants/" + name, {
            "role": "monitor.v1", "receiver": target,
            "token_sha256": hashlib.sha256(token.encode()).hexdigest()})
        for operation, fields in operations.items():
            properties = {key: {"type": kind} for key, kind in fields.items()}
            if "members" in properties:
                properties["members"]["items"] = {"type": "object"}
            optional = {"batch-generation":{"expected_main":"string"},
                        "batch-promote":{"git_publication":"string"}}.get(operation,{})
            properties.update({key:{"type":kind} for key,kind in optional.items()})
            if "repairs" in properties:
                properties["repairs"]["items"] = {"type":"object"}
            name = operation if operation.endswith(".v2") else operation + ".v1"
            admin.call("PUT", f"/connectors/{target}/operations/maintenance.{name}", {
                "description": "Ascin maintenance " + operation,
                "input_schema": {"type": "object", "properties": properties,
                                 "required": list(fields), "additionalProperties": False},
                "output_schema": {"type": "object"}})
        client = Client(url, token)
        client.call("PUT", "/jobs/" + job, {"job_type": "ascin.monitor.v1", "receiver": target})
        return client

    delivery = delivery_target("flow-native-delivery", receiver, "flow-deployment",
                               NATIVE_OPERATIONS | DISPOSABLE_BATCH_OPERATIONS)
    admin.call("PUT", "/grants/flow-native-observe", {
        "recipient": "flow-native-delivery", "job": "flow-deployment", "tool": "maintenance.observe.v1"})
    admin.call("PUT", "/grants/flow-native-release-disposable", {
        "recipient":"flow-native-delivery","job":"flow-deployment","tool":"maintenance.release-disposable.v1"})
    for operation in ("inspect-migration", "rehearse-migration", "prepare-disposable-utility", "release-failed-disposable"):
        admin.call("PUT", "/grants/flow-native-" + operation, {
            "recipient":"flow-native-delivery","job":"flow-deployment","tool":"maintenance."+operation+".v1"})
    # Individual disposable deploy still needs a single-use exact grant.
    if production_receiver:
        delivery_target("flow-native-production", production_receiver, "flow-production-batch-deployment",
                        PRODUCTION_BATCH_OPERATIONS)
        for operation in ("batch-compose.v1", "batch-compose.v2", "batch-baselines.v1", "batch-readiness.v1", "batch-prepare.v1", "batch-verify.v1"):
            admin.call("PUT",f"/dispatch-origins/flow-route/{receiver}/maintenance.{operation}")
        for operation in ("batch-generation","batch-recover"):
            admin.call("PUT",f"/dispatch-origins/flow-route/{production_receiver}/maintenance.{operation}.v1")
    return delivery


def enroll_disposable_approver(url, keys, receiver, *, admin=None):
    admin = admin or Client(url, os.environ["ASCIN_TOKEN"])
    participant = "flow-disposable-approver"
    token = credential(keys, participant)
    admin.call("PUT", "/participants/" + participant, {
        "role": "monitor.v1", "receiver": receiver,
        "token_sha256": hashlib.sha256(token.encode()).hexdigest()})
    for name, role, target, tool in (
        ("publish", "implementer.flow.v1", RECEIVER, "case.publish.v1"),
        ("deploy", "monitor.v1", receiver, "maintenance.deploy.v1"),
    ):
        admin.call("PUT", "/grant-managers/flow-disposable-" + name, {
            "participant": participant, "role": role, "receiver": target, "tool": tool})

    for purpose, role in (("builder", "builder.v1"), ("tester", "release-tester.v1"),
                          ("deployer", "deployer.v1")):
        name = "flow-native-" + purpose
        token = credential(keys, name)
        admin.call("PUT", "/participants/" + name, {
            "role": role, "receiver": RECEIVER,
            "token_sha256": hashlib.sha256(token.encode()).hexdigest()})


def credential(directory,name):
    path=directory/name
    try:
        with os.fdopen(os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w") as out:
            out.write(secrets.token_hex(32))
    except FileExistsError:
        pass
    return path.read_text().strip()


def enroll_utility_tester(url, keys, admin, name="flow-utility-tester"):
    token = credential(keys, name)
    tester = Client(url, token)
    admin.call("PUT", "/participants/"+name, {"role":"tester.v1", "receiver":RECEIVER,
               "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
    if tester.call("GET", "/registry").get("participant") != name:
        raise ValueError("utility validator did not authenticate as the enrolled Tester")
    return tester


def enroll_preflight(admin, keys):
    roles = ("flow-compile", "compile.v1"), ("flow-repair", "repair.flow.v1")
    repair = {"kind":"scoped-role", "id":"repair.flow.v1", "definition":{
        "name":"Implementer", "purpose":"Prepare a mechanical integration correction.",
        "handoff":"Report the replacement patch and independent regression result.",
        "job_type":"ascin.case.v1", "source_set":"ascin.build-sources.v3", "receiver":RECEIVER,
        "profile":"sol-6.1-medium.v1", "completion":"case.report.v1",
        "actions":["source.read.v1","artifact.read.v1","artifact.put.v1","case.check.v1",
                   "receipt.inspect.v1","case.report.v1"]}}
    path = "/invocations/enroll-publication-preflight-repair"
    receipt = admin.call("PUT",path,{"job":"flow-registration","tool":"registry.register.v1","input":repair})
    until = time.monotonic()+30
    while receipt["state"] in ("queued","running") and time.monotonic()<until:
        time.sleep(.25)
        receipt = admin.call("GET",path)
    if receipt["state"] != "succeeded":
        raise ValueError("preflight repair enrollment failed: " + str(receipt["detail"]))
    for name, role in roles:
        token = credential(keys, name)
        admin.call("PUT", "/participants/" + name, {"role":role,"receiver":RECEIVER,
                   "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
    admin.call("PUT", "/dispatch-grants/flow-route/flow-repair")


def enrollment_catalog(name):
    packaged = HERE/name
    path = packaged if packaged.is_file() else HERE.parent/"examples"/name
    return json.loads(path.read_text())


def enroll(url,keys,route, *, thread_relay_digest=None, provisioner_wake=False, disposable_callback=None, admin=None):
    admin=admin or Client(url,os.environ["ASCIN_TOKEN"])
    if disposable_callback is not None:
        from disposable_setup import host_config
        host_config(url, disposable_callback, admin)
    keys.mkdir(mode=0o700,parents=True,exist_ok=True)
    def put(path,body=None):
        return admin.call("PUT",path,body)
    registration_job = "flow-registration"
    put("/jobs/"+registration_job,{"job_type":"ascin.development.v1","receiver":RECEIVER})
    def register(item, *, alternate_purpose=None):
        ident="enroll-"+hashlib.sha256(encode(item).encode()).hexdigest()[:32]
        path="/invocations/"+ident
        request = {"job":registration_job,"tool":"registry.register.v1","input":item}
        try:
            receipt=put(path,request)
        except HTTPError as error:
            reason = error.read().decode(errors="replace").strip()
            if not ((error.code == 409 and reason == "ID already used for different invocation parameters")
                    or (error.code == 410 and reason == "invocation receipt retired; its identity cannot be reused")):
                raise
            # Older operator enrollment could use the same content ID in a
            # different job. Retry with an ID scoped to this enrollment job.
            scoped = hashlib.sha256(encode([registration_job,item]).encode()).hexdigest()[:32]
            path = "/invocations/enroll-"+scoped
            receipt = put(path,request)
        until=time.monotonic()+30
        while receipt["state"] in ("queued","running") and time.monotonic()<until:
            time.sleep(.05)
            receipt=admin.call("GET",path)
        if receipt["state"] == "failed" and receipt["detail"] == "role revision already registered" and alternate_purpose:
            # Both historical spellings use the same role and authority.
            register({**item,"definition":{**item["definition"],"purpose":alternate_purpose}})
            return
        if receipt["state"]!="succeeded":
            raise ValueError("registration failed for " + item["id"] + ": " + str(receipt["detail"]))
    def participant(name,role,receiver):
        secret=credential(keys,name)
        put("/participants/"+name,{"role":role,"receiver":receiver,"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
        # Shared and specialized Flow workers use the same granted utility actions.
        # Existing immutable role definitions and pinned assignments stay valid.
        if receiver == RECEIVER and ".flow.v" in role:
            for tool in ("case.runtime.read.v1", "case.rehearse.v1"):
                put("/grants/"+name+"-"+tool.replace(".", "-"),
                    {"recipient":name, "tool":tool})
    for profile in enrollment_catalog("maintenance-profiles.json"):
        register(profile)
    put("/connectors/flow/1",{"endpoint":"https://ascin-flow.invalid","credential_ref":"flow","expected_site":"ascin-flow"})
    secret=credential(keys,"flow-receiver")
    put("/receivers/flow/credential",{"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
    receiver=Client(url+"/receivers/flow",secret)
    receiver.call("PUT","/connectors/1/health",{"connected":True,"reported_site":"ascin-flow"})
    bindings=receiver.call("GET","/connectors")
    serving=next(b["serving"] for b in bindings if b["revision"]==1)
    put("/connectors/flow/1/select",{"expected_serving":serving})
    enrollment_schema = object_schema({key: {"type":"string"} for key in thread.ENROLLMENT_FIELDS})
    for tool,field in (("flow.start.v1","request"),("flow.status.v1","issue"),("flow.status.compact.v1","issue"),
                       ("flow.job-retire.v1","job")):
        properties = {field:{"type":"string"}}
        if tool == "flow.start.v1":
            properties["originating_thread"] = enrollment_schema
        if tool == "flow.status.compact.v1":
            properties["revision"] = {"type":"string"}
        description = "Back up and retire the caller's cancelled job" if tool == "flow.job-retire.v1" else (
            "Start a maintenance issue" if field=="request" else "Read this job's issue")
        put("/connectors/flow/operations/"+tool,{"description":description,
            "input_schema":object_schema(properties, [field]), "output_schema":{"type":"object"}})
    if thread_relay_digest:
        enroll_thread_relay(url, keys, put, register, participant, enrollment_schema,
                            thread_relay_digest, provisioner_wake)
    participant("flow-route","monitor.v1","flow")
    put("/dispatch-origins/flow-route/flow/flow.start.v1")
    roles=dict(ROLES)
    if route.get("batch_placement"):
        enrolled = set()
        for definition in batch_definitions():
            for key, name in (("implementer", "Implementer"), ("migrator", "Migrator"),
                              ("review", "Reviewer"), ("test_deployer", "Batch Test Deployer"),
                              ("accept_combined", "Batch Test Acceptor"),
                              ("installer", "Installer")):
                node = definition.get(key)
                if node is None or node["role"] in enrolled:
                    continue
                role = node["role"]
                actions = ["source.read.v1", "receipt.inspect.v1", "artifact.read.v1", "case.report.v1"]
                if role in ("batch-implementer.flow.v2","batch-migrator.flow.v2"):
                    actions.append("artifact.put.v1")
                role_definition = {
                    "name": name, "purpose": node["instruction"],
                    "handoff": "Return a case.report with the exact inspected evidence.",
                    "job_type": "ascin.case.v1", "source_set": "ascin.build-sources.v3", "receiver": RECEIVER,
                    "profile": node["profile"], "completion": "case.report.v1", "actions": actions}
                register({"kind":"scoped-role", "id":role, "definition":role_definition})
                if role == "batch-implementer.flow.v2":
                    from role_context import BATCH_IMPLEMENTER_PURPOSE, BATCH_IMPLEMENTER_BRIEF
                    register({"kind":"scoped-role", "id":BATCH_IMPLEMENTER_BRIEF,
                              "definition":{**role_definition,"purpose":BATCH_IMPLEMENTER_PURPOSE}})
                participant(node["worker"], role, RECEIVER)
                put("/dispatch-grants/flow-route/" + node["worker"])
                enrolled.add(role)
        node = MIGRATION_MEDIATOR
        register({"kind":"scoped-role","id":node["role"],"definition":{
            "name":"Mediator","purpose":node["instruction"],
            "handoff":"Record the migration disposition with exact receipts.",
            "job_type":"ascin.case.v1","source_set":"ascin.build-sources.v3","receiver":RECEIVER,
            "profile":node["profile"],"completion":"case.report.v1",
            "actions":["source.read.v1","receipt.inspect.v1","artifact.read.v1","case.report.v1"]}})
        from role_context import BATCH_MEDIATOR_BRIEF, BATCH_MEDIATOR_PURPOSE
        register({"kind":"scoped-role","id":BATCH_MEDIATOR_BRIEF,"definition":{
            "name":"Mediator","purpose":BATCH_MEDIATOR_PURPOSE,
            "handoff":"Record the migration disposition with exact receipts.",
            "job_type":"ascin.case.v1","source_set":"ascin.build-sources.v3","receiver":RECEIVER,
            "profile":node["profile"],"completion":"case.report.v1",
            "actions":["source.read.v1","receipt.inspect.v1","artifact.read.v1","case.report.v1"]}})
        participant(node["worker"],node["role"],RECEIVER)
        put("/dispatch-grants/flow-route/"+node["worker"])
        node = PROGRAM_ACCEPTOR
        register({"kind":"scoped-role","id":node["role"],"definition":{
            "name":"Batch Test Acceptor",
            # Keep the enrolled role stable. Updated test instructions belong to the assignment.
            "purpose":("Independently inspect Verify and the member regressions. Run any outstanding approved "
                       "test programs from batch_evidence.programs. To run one, report blocked with JSON "
                       '{"test_member":"member issue","recipe":{"invocation":"...","sha256":"...","size":123}}. '
                       "Use the reviewed Tester program, or write the case-specific Python program and export it "
                       "with artifact.put.v1. Read flow/acceptance_program.py for the protocol. "
                       "Inspect the receiver receipt for every installed test before passing."),
            "handoff":"Return verified program receipts.",
            "job_type":"ascin.case.v1","source_set":"ascin.build-sources.v3","receiver":RECEIVER,
            "profile":node["profile"],"completion":"case.report.v1",
            "actions":["source.read.v1","receipt.inspect.v1","artifact.read.v1","artifact.put.v1","case.report.v1"]}})
        participant(node["worker"],node["role"],RECEIVER)
        put("/dispatch-grants/flow-route/"+node["worker"])
    for name,existing in (("Batcher","Mediator"),("Production-Acceptor","Acceptor"),
                          ("Production-Deployer","Deployer")):
        if any(v.get("role")==name.lower()+".flow.v1" for v in route["steps"].values()):
            roles[name]=ROLES[existing]
    baseline=json.loads((HERE/"maintenance.json").read_text())
    briefs=enrollment_catalog("maintenance-role-briefs.json")
    for role,(profile,tools) in roles.items():
        ident=role.lower()+".flow.v1"
        alternate_purpose = None
        # The shared role definition is the stable baseline. Route instructions belong to each assignment.
        node=next((v for v in baseline["steps"].values() if v.get("role")==ident),{})
        if role not in ROLES:
            node=next(v for v in route["steps"].values() if v.get("role")==ident)
            if role == "Batcher":
                node = batch_definitions()[1]["batcher"]
            elif role == "Production-Acceptor":
                alternate_purpose = node["instruction"]
                node = {"instruction": (
                    "Check the public API of the production Ascin instance after takeover. Require evidence from a "
                    "fresh job on the installed revision. Finish by calling case.report.v1. Set outcome to exactly "
                    "one of passed, failed, blocked, clarification, or mediate. Put narrative in detail. Set evidence "
                    "to an array of settled tool invocation IDs from your own job.")}
        definition={"name":role,"purpose":node.get("instruction",role+" exception handling"),
            "handoff":"Record a case.report with your outcome and settled evidence receipt IDs.",
            "job_type":"ascin.case.v1","source_set":"ascin.build-sources.v3","receiver":RECEIVER,
            "profile":profile,"completion":"case.report.v1","actions":list(dict.fromkeys([*tools,"receipt.inspect.v1","case.report.v1"]))}
        register({"kind":"scoped-role","id":ident,"definition":definition}, alternate_purpose=alternate_purpose)
        for brief in briefs:
            if brief["role"] == ident:
                revised = {**definition, "handoff": definition["handoff"] + " " + brief["append_handoff"]}
                register({"kind":"scoped-role", "id":brief["revision"], "definition":revised})
        name="flow-"+role.lower()
        participant(name,ident,RECEIVER)
        put("/dispatch-grants/flow-route/"+name)
    if route.get("migration_packages"):
        node = route["steps"]["Migrator"]
        register({"kind":"scoped-role", "id":node["role"], "definition":{
            "name":"Migrator", "purpose":node["instruction"],
            "handoff":"Return a plan or the needed correction, with exact case receipt IDs.",
            "job_type":"ascin.case.v1", "source_set":"ascin.build-sources.v3", "receiver":RECEIVER,
            "profile":"sol-6.2-high.v1", "completion":"case.report.v1",
            "actions":["source.read.v1","artifact.read.v1","artifact.put.v1","case.check.v1",
                       "receipt.inspect.v1","case.report.v1"]}})
        participant(node["worker"],node["role"],RECEIVER)
        put("/dispatch-grants/flow-route/"+node["worker"])
    if any(node.get("compile") for node in route["steps"].values()):
        enroll_preflight(admin, keys)
    # Fallback security administration remains separate from both routing and signing.
    participant("flow-security-admin","monitor.v1","flow")
    for name,tool,role in (("flow-start","flow.start.v1","monitor.v1"),("flow-status","flow.status.v1","monitor.v1"),
                           ("flow-status-compact","flow.status.compact.v1","monitor.v1"),
                           ("flow-job-retire","flow.job-retire.v1","monitor.v1")):
        put("/grant-managers/"+name,{"participant":"flow-security-admin","role":role,"receiver":"flow","tool":tool})

    if disposable_callback is not None:
        from disposable_setup import install
        def inbox_enrollment(token_digest):
            enroll_callback_inbox(url, keys, put, register, participant, enrollment_schema, token_digest)
        install(url, keys, disposable_callback, credential=credential, admin=admin, enrollment=inbox_enrollment)


def object_schema(properties, required=None):
    return {"type":"object", "properties":properties,
            "required":list(properties) if required is None else required, "additionalProperties":False}


def scope_notice_schema(enrollment_schema):
    properties = {key:{"type":"string"} for key in ("issue", "gate", "notice", "question", "role")}
    properties["enrollment"] = enrollment_schema
    properties["decisions"] = {"type":"array", "items":object_schema({
        "type":{"type":"string"}, "non_blank":{"type":"boolean"}, "max_bytes":{"type":"integer"}})}
    return object_schema({**properties, "evidence":{"type":"array", "items":object_schema({
        "id":{"type":"string"}, "tool":{"type":"string"}})}}, list(properties))


def thread_notice_schema(enrollment_schema, *, desktop=False):
    scope = scope_notice_schema(enrollment_schema)
    properties = {**scope["properties"], "allowance":{"type":"object"}}
    if desktop:
        properties.update({field:{"type":"string"} for field in thread.ACCEPTANCE_FIELDS})
    return object_schema(properties, ["issue", "notice", "enrollment"])


def enroll_callback_inbox(url, keys, put, register, participant, enrollment_schema, token_digest):
    import callback_inbox as inbox
    put(f"/connectors/{inbox.RECEIVER}/1", {
        "endpoint":"https://ascin-disposable-inbox.invalid", "credential_ref":"callback_inbox",
        "expected_site":inbox.SITE})
    put(f"/receivers/{inbox.RECEIVER}/credential", {"token_sha256":token_digest})
    output = object_schema({**{field:{"type":"string"} for field in ("notice", "destination", "issue", "reference")},
                            "stored":{"type":"boolean"}})
    routes = (
        (inbox.SCOPE_TOOL, inbox.SCOPE_SENDER, inbox.SCOPE_JOB, inbox.SCOPE_SUBSCRIPTION,
         thread.TOPIC, thread_notice_schema(enrollment_schema)),
        (inbox.SCOPE_TOOL, inbox.SCOPE_SENDER, inbox.SCOPE_JOB, inbox.ALLOWANCE_SUBSCRIPTION,
         thread.ALLOWANCE_TOPIC, thread_notice_schema(enrollment_schema)),
        (inbox.ACCEPTANCE_TOOL, inbox.ACCEPTANCE_SENDER, inbox.ACCEPTANCE_JOB, inbox.ACCEPTANCE_SUBSCRIPTION,
         thread.ACCEPTANCE_TOPIC, object_schema({**{field:{"type":"string"} for field in thread.ACCEPTANCE_FIELDS},
                                                  "enrollment":enrollment_schema})),
    )
    for tool, sender, job, subscription, topic, schema in routes:
        put(f"/connectors/{inbox.RECEIVER}/operations/{tool}", {
            "description":"Store an opted-in disposable callback and return its receipt",
            "input_schema":schema, "output_schema":output})
        role = sender+".v1"
        register({"kind":"scoped-role", "id":role, "definition":{
            "name":"Disposable callback delivery", "purpose":"Deliver the enrolled notice to the disposable inbox.",
            "handoff":"Return the stored notice reference.",
            "receiver":inbox.RECEIVER, "job_type":"ascin.monitor.v1", "source_set":"ascin.no-sources.v1",
            "profile":"sol-6.1-medium.v1", "completion":tool, "actions":[tool]}})
        participant(sender, role, inbox.RECEIVER)
        client = Client(url, credential(keys, sender))
        client.call("PUT", f"/jobs/{job}", {"job_type":"ascin.monitor.v1", "receiver":inbox.RECEIVER})
        client.call("PUT", f"/jobs/{job}/subscriptions/{subscription}", {
            "topic":topic, "sender":"participant:"+sender, "tool":tool, "template":{"$packet":"/body"}})


def enroll_thread_relay(url, keys, put, register, participant, enrollment_schema, token_digest,
                        enable_wake=False):
    put(f"/connectors/{thread.RECEIVER}/1", {
        "endpoint":"https://ascin-thread-relay.invalid", "credential_ref":"thread_relay",
        "expected_site":thread.SITE})
    put(f"/receivers/{thread.RECEIVER}/credential", {"token_sha256":token_digest})
    put(f"/connectors/{thread.RECEIVER}/operations/{thread.TOOL}", {
        "description":"Post the opted-in owner scope question in the originating app thread",
        "input_schema":thread_notice_schema(enrollment_schema, desktop=True),
        "output_schema":object_schema({
            **{key:{"type":"string"} for key in ("thread", "notice", "follow_up", "queue_id", "delivery", "diagnostic")},
            "processing":{"type":"string"}}, ["thread", "notice"])})
    role = "thread-delivery.v1"
    register({"kind":"scoped-role", "id":role, "definition":{
        "name":"Thread delivery", "purpose":"Deliver Flow owner scope notices.",
        "handoff":"Return the posted app follow-up reference.",
        "receiver":thread.RECEIVER, "job_type":"ascin.monitor.v1", "source_set":"ascin.no-sources.v1",
        "profile":"sol-6.1-medium.v1", "completion":thread.TOOL, "actions":[thread.TOOL]}})
    participant(thread.DELIVERY, role, thread.RECEIVER)
    client = Client(url, credential(keys, thread.DELIVERY))
    client.call("PUT", f"/jobs/{thread.JOB}", {"job_type":"ascin.monitor.v1", "receiver":thread.RECEIVER})
    for subscription, topic in (("flow-owner-scope", thread.TOPIC),
                                ("flow-owner-acceptance", thread.ACCEPTANCE_TOPIC),
                                ("flow-owner-allowance", thread.ALLOWANCE_TOPIC)):
        client.call("PUT", f"/jobs/{thread.JOB}/subscriptions/{subscription}", {
            "topic":topic, "sender":"participant:" + thread.DELIVERY, "tool":thread.TOOL,
            "template":{"$packet":"/body"}})
    if enable_wake:
        put(f"/connectors/{thread.RECEIVER}/operations/{provisioner.TOOL}", {
            "description":"Wake the enrolled Provisioner to release settled role lanes",
            "input_schema":object_schema({"request_id":{"type":"string"},
                                          "threads":{"type":"array","items":{"type":"string"}},
                                          "assignments":{"type":"array","items":{"type":"string"}}},
                                         ["request_id","threads"]),
            "output_schema":object_schema({field:{"type":"string"}
                                           for field in ("request_id","thread","follow_up","delivery")})})
        role = "provisioning-desktop.v1"
        register({"kind":"scoped-role","id":role,"definition":{
            "name":"Request desktop lane release", "purpose":"Wake the enrolled Provisioner.",
            "handoff":"Return the queued message reference and the resume status.",
            "receiver":thread.RECEIVER, "job_type":"ascin.monitor.v1", "source_set":"ascin.no-sources.v1",
            "profile":"sol-6.1-medium.v1", "completion":provisioner.TOOL, "actions":[provisioner.TOOL]}})
        participant(provisioner.DISPATCHER, role, thread.RECEIVER)
        Client(url, credential(keys, provisioner.DISPATCHER)).call("PUT", f"/jobs/{provisioner.JOB}",
            {"job_type":"ascin.monitor.v1", "receiver":thread.RECEIVER})


def reconcile_profile(admin, keys, definition, profile):
    """Reapply reviewed enrollment after a release switch without starting services.

    Bootstrap authority belongs to protected host configuration. Profiles contain
    enrollment policy, never credentials. Replay preserves participant secrets.
    """
    allowed = {"native_receiver", "production_receiver", "automatic_disposable",
               "batch_delivery", "disposable_callback", "thread_relay_digest", "provisioner_wake"}
    if not isinstance(profile, dict) or set(profile) - allowed:
        raise ValueError("unsupported enrollment profile fields")
    native, production = profile.get("native_receiver"), profile.get("production_receiver")
    for receiver in (native, production):
        if receiver is not None and (not isinstance(receiver, str) or
                not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,63}", receiver)):
            raise ValueError("invalid enrollment receiver")
    for name in ("automatic_disposable", "batch_delivery", "provisioner_wake"):
        if name in profile and type(profile[name]) is not bool:
            raise ValueError("enrollment flags must be boolean")
    if production and (not native or production == native):
        raise ValueError("production enrollment requires a separate native receiver")
    if profile.get("batch_delivery") and not production:
        raise ValueError("batch enrollment requires both receivers")
    if profile.get("automatic_disposable") and (not native or
            definition["steps"].get("Deploy", {}).get("operation") != "maintenance.deploy.v1"):
        raise ValueError("automatic disposable enrollment requires the native maintenance route")
    if profile.get("disposable_callback") and profile.get("thread_relay_digest"):
        raise ValueError("callback and external thread relay enrollment conflict")
    if profile.get("provisioner_wake") and not profile.get("thread_relay_digest"):
        raise ValueError("Provisioner wake requires external relay enrollment")
    route = batch_route(definition) if profile.get("batch_delivery") else definition
    enroll(admin.url, keys, route, admin=admin,
           thread_relay_digest=profile.get("thread_relay_digest"),
           provisioner_wake=profile.get("provisioner_wake", False),
           disposable_callback=profile.get("disposable_callback"))
    if native:
        enroll_native_delivery(admin.url, keys, native, production, admin=admin)
    if profile.get("automatic_disposable"):
        enroll_disposable_approver(admin.url, keys, native, admin=admin)
    return {"route_sha256": hashlib.sha256(encode(route).encode()).hexdigest(),
            "native_receiver":native, "production_receiver":production}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("credentials",type=Path)
    parser.add_argument("--definition",type=Path,default=HERE/"maintenance.json")
    parser.add_argument("--profile", type=Path, help="reviewed local activation enrollment profile")
    parser.add_argument("--native-receiver", help="enrolled receiver for the native maintenance operations")
    parser.add_argument("--production-receiver", help="separately enrolled batch production receiver")
    parser.add_argument("--thread-relay-token-sha256", help="digest of the Core receiver token held by the app relay")
    parser.add_argument("--disposable-callback", type=Path,
                        help="install the durable callback inbox and fixture on the named disposable hub")
    parser.add_argument("--provisioner-wake", action="store_true")
    parser.add_argument("--automatic-disposable", action="store_true")
    parser.add_argument("--batch-delivery", action="store_true")
    parser.add_argument("--utility-tester", action="store_true",
                        help="enroll a separate participant for registered utility validation")
    args=parser.parse_args()
    if args.profile:
        if any((args.native_receiver, args.production_receiver, args.disposable_callback,
                args.thread_relay_token_sha256, args.provisioner_wake, args.automatic_disposable,
                args.batch_delivery, args.utility_tester)):
            parser.error("--profile cannot be combined with individual enrollment options")
        os.umask(0o077)
        result = reconcile_profile(Client(args.core, os.environ["ASCIN_TOKEN"]), args.credentials,
                                   json.loads(args.definition.read_text()), json.loads(args.profile.read_text()))
        print(json.dumps(result, sort_keys=True))
        raise SystemExit(0)
    if args.disposable_callback and args.thread_relay_token_sha256:
        parser.error("use either the disposable callback installer or an external thread relay")
    if args.provisioner_wake and not args.thread_relay_token_sha256:
        parser.error("--provisioner-wake requires --thread-relay-token-sha256")
    if args.production_receiver and not args.native_receiver:
        parser.error("--production-receiver requires --native-receiver")
    definition = json.loads(args.definition.read_text())
    if args.batch_delivery:
        if not args.production_receiver:
            parser.error("--batch-delivery requires two enrolled receivers")
        definition=batch_route(definition)
    if args.automatic_disposable and (not args.native_receiver or
            definition["steps"].get("Deploy", {}).get("operation") != "maintenance.deploy.v1"):
        parser.error("--automatic-disposable requires a native maintenance route and --native-receiver")
    os.umask(0o077)
    enroll(args.core, args.credentials, definition,
           thread_relay_digest=args.thread_relay_token_sha256, provisioner_wake=args.provisioner_wake,
           disposable_callback=json.loads(args.disposable_callback.read_text()) if args.disposable_callback else None)
    if args.native_receiver:
        enroll_native_delivery(args.core,args.credentials,args.native_receiver,args.production_receiver)
    if args.automatic_disposable:
        enroll_disposable_approver(args.core, args.credentials, args.native_receiver)
    if args.utility_tester:
        enroll_utility_tester(args.core, args.credentials, Client(args.core, os.environ["ASCIN_TOKEN"]))
