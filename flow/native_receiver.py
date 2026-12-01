"""Deliver signed Ascin releases and verify the installed API through an enrolled receiver."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import shutil
import subprocess
import time
from urllib.error import HTTPError, URLError

from ascin_flow import Client, encode


OPERATIONS = {
    "maintenance.deploy.v1": ("disposable", True),
    "maintenance.observe.v1": ("disposable", False),
    "maintenance.promote.v1": ("production", True),
    "maintenance.observe-production.v1": ("production", False),
}


def read(path):
    return json.loads(path.read_text())


def identifier(value):
    if not isinstance(value,str) or not re.fullmatch(r"[A-Za-z0-9-]{1,64}",value):
        raise ValueError("invalid native receipt ID")
    return value


class NativeTargets:
    def __init__(self, core, hosts, approvals):
        self.core = core
        self.hosts = hosts
        self.approvals = approvals

    def record(self, ident, tool):
        result = self.core.call("GET", "/invocations/"+identifier(ident))
        if result["state"]!="succeeded" or result["tool"]!=tool:
            raise ValueError("missing successful "+tool+" receipt")
        return result

    def receipt(self, ident, tool):
        return self.record(ident,tool)["result"]

    def occurrence(self, record):
        job=record["job"]["id"]
        if not job.startswith("work-"):
            raise ValueError("expected a Flow occurrence receipt")
        return self.core.call("GET","/occurrences/"+identifier(job.removeprefix("work-")))

    def inspect(self, host, expected):
        config = read(host/"host.json")
        api = Client("http://127.0.0.1:"+str(config["port"]),(host/"service.token").read_text().strip())
        state = api.call("GET","/hub")
        journal = read(host/"journal.json")
        selected = journal["selected"]
        if journal["pending"] or state["generation"]!=selected["generation"] or state["release"]!=expected["release"]:
            raise ValueError("target did not confirm the expected selection")
        artifact = selected["artifact_sha256"]
        if artifact!=expected["artifact_sha256"] or selected["release_id"]!=state["release"]:
            raise ValueError("target selected a different artifact")
        with (host/"artifacts"/artifact).open("rb") as binary:
            if hashlib.file_digest(binary,"sha256").hexdigest()!=artifact:
                raise ValueError("serving artifact digest differs")
        return api, state

    def deploy(self, work, target, host):
        inputs=work["input"]
        publication_id=identifier(inputs["publication_receipt"])
        publication_record=self.record(publication_id,"case.publish.v1")
        publication=publication_record["result"]
        if publication!=inputs["publication"]:
            raise ValueError("publication differs from the reviewed case receipt")
        directory=self.approvals/publication_id
        stage=read(directory/"stage.json")
        if stage["commit"]!=publication["commit"]:
            raise ValueError("prepared release does not match the reviewed commit")
        if "artifact_sha256" in publication and stage["artifact_sha256"]!=publication["artifact_sha256"]:
            raise ValueError("prepared release does not match the reviewed build artifact")
        if target=="production":
            verified=self.receipt(inputs["disposable_verification"],"maintenance.observe.v1")
            acceptance=self.record(inputs["disposable_acceptance"],"case.report.v1")
            accepted=self.occurrence(acceptance)
            if (acceptance["result"]["outcome"]!="passed" or verified["commit"]!=publication["commit"]
                or verified["publication_receipt"]!=publication_id or not verified.get("api_evidence")
                or accepted["worker"]!="flow-acceptor" or accepted["report_id"]!=acceptance["id"]
                or accepted["issue"]!=self.occurrence(publication_record)["issue"]
                or verified["artifact_sha256"]!=inputs["accepted_artifact"]
                or inputs["accepted_artifact"]!=stage["artifact_sha256"]):
                raise ValueError("production requires passing disposable evidence for the same artifact")
        request=directory/(target+".json")
        signature=directory/(target+".sig")
        signed=read(request)
        if signed["release_id"]!=stage["publication"] or signed["manifest_sha256"]!=stage["manifest_sha256"] or signed["release_evidence_sha256"]!=stage["release_evidence_sha256"]:
            raise ValueError("signed activation differs from the prepared release")
        if target == "production":
            tx = identifier(signed["transaction_id"])
            incoming = host/"approvals"
            for source,suffix in ((request,"json"),(signature,"sig")):
                destination=incoming/(tx+"."+suffix)
                if destination.exists():
                    if destination.read_bytes()!=source.read_bytes():
                        raise ValueError("signed approval conflicts with recorded transaction")
                else:
                    temporary=destination.with_suffix(".new-"+suffix)
                    shutil.copyfile(source,temporary)
                    temporary.replace(destination)
            job="native-activate-"+tx[:45]
            self.core.call("PUT","/jobs/"+job,{"receiver":"ascin.coordination","job_type":"ascin.release.v3"})
            receipt=self.core.call("PUT","/invocations/"+tx,{"job":job,"tool":"release.activate.v1",
                                                            "input":{"release_id":stage["publication"]}})
            if receipt["state"] in ("queued","running","waiting","handoff"):
                raise TimeoutError("waiting for launcher confirmation")
            if receipt["state"]!="succeeded":
                raise ValueError("native activation "+receipt["state"]+": "+str(receipt.get("detail")))
        else:
            # The launcher verifies the signature, host, expected generation and staged evidence.
            subprocess.run(["/usr/bin/python3","-B",host/"bootstrap/launcher_bootstrap.py",host,"exec","submit",request,signature],
                           check=True,capture_output=True,timeout=90)
        result={"release":stage["publication"],"commit":publication["commit"],"artifact_sha256":stage["artifact_sha256"],
                "publication_receipt":publication_id}
        _, state=self.inspect(host,result)
        return {**result,"generation":state["generation"]}

    def observe(self, work, target, host):
        tool="maintenance.promote.v1" if target=="production" else "maintenance.deploy.v1"
        deployed=self.receipt(work["input"]["deployment_receipt"],tool)
        api,state=self.inspect(host,deployed)
        probe=read(self.approvals/identifier(deployed["publication_receipt"])/"probe.json")
        if not probe or probe["artifact_sha256"]!=deployed["artifact_sha256"] or not probe["requests"]:
            raise ValueError("a reviewed API acceptance probe is required for the artifact")
        run=identifier(work["id"])

        def materialize(value):
            if isinstance(value,str):
                return value.replace("{run}",run).replace("{commit}",deployed["commit"])
            if isinstance(value,list):
                return [materialize(item) for item in value]
            if isinstance(value,dict):
                return {key:materialize(item) for key,item in value.items()}
            return value

        receipts=[]
        for request in probe["requests"]:
            check=materialize(request)
            # The protected probe config selects API resources on the enrolled target only.
            path=check["path"]
            if not path.startswith("/") or path.startswith("//") or "://" in path:
                raise ValueError("expected a local Core API path")
            reply=api.call(check["method"],path,check.get("body"))
            if check.get("wait"):
                if not path.startswith("/invocations/"):
                    raise ValueError("only invocation probes may wait for a result")
                deadline=time.monotonic()+30
                while reply["state"] in ("queued","running","remote-queued","remote-running") and time.monotonic()<deadline:
                    time.sleep(.1)
                    reply=api.call("GET",path)
                if reply["state"]!="succeeded":
                    raise ValueError("installed invocation failed acceptance at "+path)
            value=reply
            for key in check["field"]:
                value=value[key]
            if value!=check["equals"]:
                raise ValueError("installed API failed acceptance at "+path)
            receipts.append({"path":path,"observed":value})
        return {**deployed,"generation":state["generation"],"api_evidence":receipts}

    def run(self, work):
        target,mutating=OPERATIONS[work["tool"]]
        host=self.hosts[target]
        return self.deploy(work,target,host) if mutating else self.observe(work,target,host)


def cycle(db, receiver, targets):
    work=receiver.call("POST","/claim")
    if not work:
        return
    saved=db.execute("SELECT attempt,outcome FROM deliveries WHERE id=?",(work["id"],)).fetchone()
    if saved:
        attempt,outcome=saved
        if attempt!=work["attempt"]:
            raise ValueError("native receiver attempt changed")
    else:
        attempt=work["attempt"]
        try:
            outcome=encode(targets.run(work))
        except HTTPError as error:
            if error.code>=500:
                raise
            outcome=encode({"error":error.read(512).decode(errors="replace")})
        except (KeyError,ValueError,subprocess.CalledProcessError) as error:
            outcome=encode({"error":str(error)[:512]})
        # Missing staging files and service interruptions leave the attempt open.
        with db:
            db.execute("INSERT INTO deliveries VALUES(?,?,?)",(work["id"],attempt,outcome))
    receiver.call("PUT","/outcomes/"+work["id"],{"attempt":attempt,"outcome":json.loads(outcome)})


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("receiver")
    parser.add_argument("state",type=Path)
    parser.add_argument("approvals",type=Path)
    parser.add_argument("disposable",type=Path)
    parser.add_argument("production",type=Path)
    args=parser.parse_args()
    os.umask(0o077)
    import fcntl
    core=Client(args.core,os.environ["ASCIN_NATIVE_CONTROL_TOKEN"])
    receiver=Client(args.core+"/receivers/"+args.receiver,os.environ["ASCIN_RECEIVER_TOKEN"])
    targets=NativeTargets(core,{"disposable":args.disposable.resolve(),"production":args.production.resolve()},args.approvals)
    with open(str(args.state)+".lock","a") as lock, closing(sqlite3.connect(args.state)) as db:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        db.execute("CREATE TABLE IF NOT EXISTS deliveries(id TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome TEXT NOT NULL)")
        health_at=0
        while True:
            try:
                if time.monotonic()>=health_at:
                    for binding in receiver.call("GET","/connectors"):
                        if not binding["revoked"] and binding["spec"]["expected_site"]==args.receiver:
                            receiver.call("PUT",f"/connectors/{binding['revision']}/health",
                                          {"connected":True,"reported_site":args.receiver})
                    health_at=time.monotonic()+20
                cycle(db,receiver,targets)
            except (URLError,FileNotFoundError,TimeoutError,subprocess.TimeoutExpired):
                time.sleep(2)
            time.sleep(.25)


if __name__=="__main__":
    main()
