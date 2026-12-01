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
    for role,(profile,tools) in ROLES.items():
        node=next((v for v in route["steps"].values() if v.get("role")==role.lower()+".flow.v1"),{})
        ident=role.lower()+".flow.v1"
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
    args=parser.parse_args()
    os.umask(0o077)
    enroll(args.core,args.credentials,json.loads((HERE/"maintenance.json").read_text()))
