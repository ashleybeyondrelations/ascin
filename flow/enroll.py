#!/usr/bin/env python3
"""Enroll the Ascin maintenance workflow in a Core hub. Run with bootstrap authority."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import time

from ascin_flow import Client, encode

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
    "promote": {"publication": "object", "publication_receipt": "string", "accepted_artifact": "string",
                "disposable_verification": "string", "disposable_acceptance": "string"},
    "observe-production": {"deployment_receipt": "string"},
}


def enroll_native_delivery(url, keys, receiver):
    """Bind Flow's delivery identity and the target jobs to an enrolled native receiver."""
    admin = Client(url, os.environ["ASCIN_TOKEN"])
    participant = "flow-native-delivery"
    token = credential(keys, participant)
    admin.call("PUT", "/participants/" + participant, {
        "role": "monitor.v1", "receiver": receiver,
        "token_sha256": hashlib.sha256(token.encode()).hexdigest()})
    delivery = Client(url, token)
    for operation, fields in NATIVE_OPERATIONS.items():
        admin.call("PUT", f"/connectors/{receiver}/operations/maintenance.{operation}.v1", {
            "description": "Ascin maintenance " + operation,
            "input_schema": {"type": "object", "properties": {k: {"type": v} for k,v in fields.items()},
                             "required": list(fields), "additionalProperties": False},
            "output_schema": {"type": "object"}})
    for job, operation in (("flow-deployment", "observe"), ("flow-production-deployment", "observe-production")):
        delivery.call("PUT", "/jobs/" + job, {"job_type": "ascin.monitor.v1", "receiver": receiver})
        admin.call("PUT", "/grants/flow-native-" + operation, {
            "recipient": participant, "job": job, "tool": "maintenance." + operation + ".v1"})
    # Mutating operations use single-use grants bound to the exact invocation inputs.
    return delivery


def credential(directory,name):
    path=directory/name
    try:
        with os.fdopen(os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w") as out:
            out.write(secrets.token_hex(32))
    except FileExistsError:
        pass
    return path.read_text().strip()


def enroll(url,keys,route):
    admin=Client(url,os.environ["ASCIN_TOKEN"])
    keys.mkdir(mode=0o700,parents=True,exist_ok=True)
    def put(path,body=None):
        return admin.call("PUT",path,body)
    put("/jobs/flow-registration",{"job_type":"ascin.development.v1","receiver":RECEIVER})
    def register(item):
        ident="enroll-"+hashlib.sha256(encode(item).encode()).hexdigest()[:32]
        path="/invocations/"+ident
        receipt=put(path,{"job":"flow-registration","tool":"registry.register.v1","input":item})
        until=time.monotonic()+30
        while receipt["state"] in ("queued","running") and time.monotonic()<until:
            time.sleep(.05)
            receipt=admin.call("GET",path)
        if receipt["state"]!="succeeded":
            raise ValueError("registration failed: "+str(receipt["detail"]))
    def participant(name,role,receiver):
        secret=credential(keys,name)
        put("/participants/"+name,{"role":role,"receiver":receiver,"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
    for profile in json.loads((HERE.parent/"examples/maintenance-profiles.json").read_text()):
        register(profile)
    put("/connectors/flow/1",{"endpoint":"https://ascin-flow.invalid","credential_ref":"flow","expected_site":"ascin-flow"})
    secret=credential(keys,"flow-receiver")
    put("/receivers/flow/credential",{"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
    receiver=Client(url+"/receivers/flow",secret)
    receiver.call("PUT","/connectors/1/health",{"connected":True,"reported_site":"ascin-flow"})
    bindings=receiver.call("GET","/connectors")
    serving=next(b["serving"] for b in bindings if b["revision"]==1)
    put("/connectors/flow/1/select",{"expected_serving":serving})
    for tool,field in (("flow.start.v1","request"),("flow.status.v1","issue")):
        put("/connectors/flow/operations/"+tool,{"description":"Start a maintenance issue" if field=="request" else "Read this job's issue",
            "input_schema":{"type":"object","properties":{field:{"type":"string"}},"required":[field],"additionalProperties":False},
            "output_schema":{"type":"object"}})
    participant("flow-route","monitor.v1","flow")
    put("/dispatch-origins/flow-route/flow/flow.start.v1")
    roles=dict(ROLES)
    for name,existing in (("Production-Acceptor","Acceptor"),("Production-Deployer","Deployer")):
        if any(v.get("role")==name.lower()+".flow.v1" for v in route["steps"].values()):
            roles[name]=ROLES[existing]
    baseline=json.loads((HERE/"maintenance.json").read_text())
    for role,(profile,tools) in roles.items():
        ident=role.lower()+".flow.v1"
        # The shared role definition is the stable baseline. Route instructions belong to each assignment.
        node=next((v for v in baseline["steps"].values() if v.get("role")==ident),{})
        if role not in ROLES:
            node=next(v for v in route["steps"].values() if v.get("role")==ident)
        register({"kind":"scoped-role","id":ident,"definition":{"name":role,"purpose":node.get("instruction",role+" exception handling"),
            "handoff":"Record a case.report with your outcome and settled evidence receipt IDs.",
            "job_type":"ascin.case.v1","source_set":"ascin.build-sources.v3","receiver":RECEIVER,
            "profile":profile,"completion":"case.report.v1","actions":list(dict.fromkeys([*tools,"receipt.inspect.v1","case.report.v1"]))}})
        name="flow-"+role.lower()
        participant(name,ident,RECEIVER)
        put("/dispatch-grants/flow-route/"+name)
    # Fallback security administration remains separate from both routing and signing.
    participant("flow-security-admin","monitor.v1","flow")
    for name,tool,role in (("flow-start","flow.start.v1","monitor.v1"),("flow-status","flow.status.v1","monitor.v1")):
        put("/grant-managers/"+name,{"participant":"flow-security-admin","role":role,"receiver":"flow","tool":tool})


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("credentials",type=Path)
    parser.add_argument("--definition",type=Path,default=HERE/"maintenance.json")
    parser.add_argument("--native-receiver", help="enrolled receiver for the native maintenance operations")
    args=parser.parse_args()
    os.umask(0o077)
    enroll(args.core,args.credentials,json.loads(args.definition.read_text()))
    if args.native_receiver:
        enroll_native_delivery(args.core,args.credentials,args.native_receiver)
