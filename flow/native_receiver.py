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
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request

from ascin_flow import Client, SCRATCH_CLEANUP_ISSUE, digest, encode
from native_release import invoke, prepare, reviewed_candidate, snapshot_input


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


def install_staged_file(source, destination, expected):
    if destination.exists():
        with destination.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError("installed file differs from its receipt")
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
        temporary = Path(scratch)/destination.name
        shutil.copy2(source, temporary)
        with temporary.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError("copied file differs from its receipt")
        temporary.replace(destination)


class DisposablePreparation:
    def __init__(self, policy, host, production, clients):
        self.policy, self.host, self.clients = policy, host, clients
        self.production = production
        self.staging = Path(policy["staging_root"]).resolve()
        self.key = Path(policy["approval_key"]).resolve()
        config = read(host/"host.json")
        if (host == production or host.is_relative_to(production) or production.is_relative_to(host)
                or self.staging.is_relative_to(production) or self.key.is_relative_to(production)
                or (config["host_id"], config["hub_id"]) != (policy["host_id"], policy["hub_id"])):
            raise ValueError("policy must bind to a separate disposable host and hub")
        public_key = subprocess.check_output(["openssl", "pkey", "-in", self.key, "-pubout"], timeout=5)
        production_key = production/"approval.pub"
        if public_key != (host/"approval.pub").read_bytes() or (
                production_key.exists() and public_key == production_key.read_bytes()):
            raise ValueError("automatic preparation requires the disposable-only signing key")

    def package(self, directory, publication, receipt, issue, *, attempt=None):
        config = self.policy
        journal = read(self.host/"journal.json")
        previous = journal["selected"]
        if journal["pending"] or not previous:
            raise TimeoutError("waiting for a confirmed disposable baseline")
        if (previous["host_id"], journal["hub_id"]) != (config["host_id"], config["hub_id"]):
            raise ValueError("disposable baseline differs from the enrolled policy")
        recipe = config["cases"].get(issue, config.get("default"))
        if not recipe:
            raise ValueError("no enrolled disposable acceptance probe for this case")
        schema = recipe["schema_version"]
        if type(schema) is not int or schema < previous["schema_version"]:
            raise ValueError("disposable policy requires a supported target schema")
        changes_schema=schema!=previous["schema_version"]
        migrations=recipe.get("migration_paths",{}).get(previous["release_id"]) if changes_schema else None
        if changes_schema and not migrations:
            raise ValueError("Migrator must enroll a path from the exact disposable release")
        requests = recipe["requests"]
        if not isinstance(requests, list) or not requests:
            raise ValueError("automatic disposable activation requires a registered acceptance probe")
        artifact = receipt["artifact_sha256"]
        if not receipt.get("build") or not re.fullmatch(r"[0-9a-f]{64}", artifact):
            raise ValueError("expected the retained preflight artifact digest")
        snapshot=None
        if changes_schema:
            snapshot=snapshot_input(self.production,self.host,
                                    "individual-"+digest([publication,previous["release_id"],previous["generation"]])[:28])
        try:
            options={"attempt":attempt} if attempt else {}
            if migrations:
                options.update(migrations=migrations,snapshot=snapshot)
            stage = prepare(*self.clients, publication, schema,
                            {"release": previous["release_id"], "schema_version": previous["schema_version"]},
                            **options)
        except RuntimeError as error:
            raise ValueError(str(error)) from error
        if stage["artifact_sha256"] != artifact or stage["commit"] != receipt["commit"]:
            raise ValueError("prepared release differs from the independent review and build")
        evidence = stage["release_evidence_sha256"]
        if not re.fullmatch(r"[0-9a-f]{64}", evidence):
            raise ValueError("invalid staged release evidence digest")
        for subdir, name, checksum in (("artifacts", artifact, artifact),
                                      ("releases", evidence+".json", evidence)):
            install_staged_file(self.staging/subdir/name, self.host/subdir/name, checksum)
        signed = {
            "version": 1, "action": "activate", "transaction_id": "test-" + digest(publication)[:40],
            "host_id": config["host_id"], "hub_id": config["hub_id"],
            "expected_generation": previous["generation"], "release_id": stage["publication"],
            "manifest_sha256": stage["manifest_sha256"], "release_evidence_sha256": evidence,
            "dataset_id": previous["dataset_id"],
        }
        if changes_schema:
            signed["dataset_id"]="individual-data-"+digest(publication)[:32]
            signed["drain_seconds"]=config.get("drain_seconds",30)
        directory.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=directory.parent) as scratch:
            package = Path(scratch)/"package"
            package.mkdir()
            (package/"stage.json").write_text(encode(stage))
            (package/"probe.json").write_text(encode({"artifact_sha256": artifact, "requests": requests}))
            doc = package/"disposable.json"
            doc.write_text(encode(signed))
            subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", self.key,
                            "-in", doc, "-out", package/"disposable.sig"], check=True, timeout=5)
            package.rename(directory)


class NativeTargets:
    def __init__(self, core, hosts, approvals, disposable=None):
        self.core = core
        self.hosts = hosts
        self.approvals = approvals
        self.disposable = disposable
        self.batch = None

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

    @staticmethod
    def inspect_artifact(host, artifact):
        if not re.fullmatch(r"[a-f0-9]{64}",artifact):
            raise ValueError("invalid native artifact digest")
        with (host/"artifacts"/artifact).open("rb") as binary:
            return hashlib.file_digest(binary,"sha256").hexdigest()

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
        if self.inspect_artifact(host,artifact)!=artifact:
            raise ValueError("serving artifact digest differs")
        return api, state

    @staticmethod
    def activate_managed(api, approved):
        tx=identifier(approved["transaction_id"])
        job="native-activate-"+tx[:45]
        api.call("PUT","/jobs/"+job,{"receiver":"ascin.coordination","job_type":"ascin.release.v3"})
        receipt=api.call("PUT","/invocations/"+tx,{"job":job,"tool":"release.activate.v1",
                                                  "input":{"release_id":approved["release_id"]}})
        if receipt["state"] in ("queued","running","waiting","handoff"):
            raise TimeoutError("waiting for launcher confirmation")
        if receipt["state"]!="succeeded":
            raise ValueError("native activation "+receipt["state"]+": "+str(receipt.get("detail")))

    def deploy(self, work, target, host):
        inputs=work["input"]
        publication_id=identifier(inputs["publication_receipt"])
        publication_record, publication = reviewed_candidate(self.core, publication_id, allow_preflight=target=="disposable")
        if publication!=inputs["publication"]:
            raise ValueError("publication differs from the reviewed case receipt")
        directory=self.approvals/publication_id
        if target == "disposable" and self.disposable and not directory.exists():
            origin = self.occurrence(publication_record)
            self.disposable.package(directory, publication_id, publication, origin["issue"], attempt=work["id"])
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
        if target == "production" or "drain_seconds" in signed:
            tx=identifier(signed["transaction_id"])
            incoming=host/"approvals"
            for source,suffix in ((request,"json"),(signature,"sig")):
                destination=incoming/(tx+"."+suffix)
                if destination.exists():
                    if destination.read_bytes()!=source.read_bytes():
                        raise ValueError("signed approval conflicts with recorded transaction")
                else:
                    temporary=destination.with_suffix(".new-"+suffix)
                    shutil.copyfile(source,temporary)
                    temporary.replace(destination)
            if target=="production":
                api=self.core
            else:
                port=read(host/"host.json")["port"]
                api=Client("http://127.0.0.1:"+str(port),(host/"service.token").read_text().strip())
            self.activate_managed(api,signed)
        else:
            # The launcher verifies the signature, host, expected generation and staged evidence.
            subprocess.run(["/usr/bin/python3","-B",host/"bootstrap/launcher_bootstrap.py",host,"exec","submit",request,signature],
                           check=True,capture_output=True,timeout=90)
        result={"release":stage["publication"],"commit":publication["commit"],"artifact_sha256":stage["artifact_sha256"],
                "publication_receipt":publication_id}
        _, state=self.inspect(host,result)
        if "drain_seconds" in signed:
            transaction=read(host/"journal.json")["transactions"][signed["transaction_id"]]
            if transaction["phase"]!="confirmed" or transaction["target"]["generation"]!=state["generation"]:
                raise ValueError("signed migration transaction is not the serving selection")
            if transaction.get("migration"):
                result["migration"]={"previous_release":transaction["previous"]["release_id"],
                                     "dataset_id":transaction["target"]["dataset_id"],
                                     **transaction["migration"]}
        return {**result,"generation":state["generation"]}

    def scratch_cleanup_probe(self, api, host, work, deployed, publication, case):
        if (case["issue"] != SCRATCH_CLEANUP_ISSUE or host != self.hosts["disposable"]
            or host == self.hosts["production"] or case["worker"] not in ("flow-implementer", "flow-reviewer")
            or case["report"]["outcome"] != "passed"):
            raise ValueError("scratch acceptance requires this case's disposable host and publication")

        release_id = deployed["release"]
        release = self.receipt(release_id, "release.publish.v1")
        manifest = release["manifest"]
        artifact = deployed["artifact_sha256"]
        if not re.fullmatch(r"[0-9a-f]{64}", artifact):
            raise ValueError("invalid installed artifact digest")
        build = self.record(manifest["build"], "coordination.preflight-build.v1")
        check = self.record(manifest["check"], "coordination.check.v1")
        review = self.record(publication["check"], "case.check.v1")
        if (release["release_id"] != release_id or build["id"] != publication["build"]
            or build["job"]["candidate"] != review["id"] or not build["result"]["passed"]
            or not review["result"]["passed"] or manifest["source"]["commit"] != deployed["commit"]
            or publication["commit"] != deployed["commit"]
            or any(review["result"][key] != publication[key] for key in ("base", "commit", "tree"))
            or any(r["job"]["source_commits"]["coordination-source"] != deployed["commit"]
                   for r in (build, check))
            or any(sha != artifact for sha in
                   (manifest["artifact_sha256"], publication["artifact_sha256"], build["artifact_sha256"]))):
            raise ValueError("scratch acceptance evidence differs from the installed publication")

        patch, regression = (review["result"][key] for key in ("patch", "regression"))
        tester = self.occurrence(self.record(regression["invocation"], "artifact.put.v1"))
        baselines = [e["id"] for e in tester["exports"] if e["tool"] == "case.check.v1"
                     and e["result"].get("passed") is False and e["result"].get("patch") is None
                     and e["result"]["regression"] == regression
                     and e["result"]["base"] == publication["base"]]
        if (tester["issue"] != case["issue"] or tester["worker"] != "flow-tester"
            or tester["report"]["outcome"] != "passed" or not baselines):
            raise ValueError("scratch acceptance requires the original reported failing baseline")
        baseline = self.record(baselines[-1], "case.check.v1")["id"]

        route = "/disposable-scratch/" + case["issue"]
        if api.call("GET", route) != {"host":str(host)}:
            raise ValueError("installed scratch API belongs to a different host")
        publication_id = identifier(deployed["publication_receipt"])
        # The coordinating hub can still run the older worker, whose preflight
        # checkout is ephemeral. Make two real jobs on the installed disposable
        # worker so both scratch targets have settled, observable owners.
        verification = identifier(work["id"])
        run = "scratch-" + digest([case["issue"], publication_id])[:32]
        metadata = {"receiver":"ascin.coordination", "job_type":"ascin.case.v1"}
        self.core.call("PUT", "/jobs/" + run, metadata)
        api.call("PUT", "/jobs/" + run, metadata)

        def call_tool(client, ident, job, tool, inputs=None):
            try:
                return invoke(client, ident, job, tool, inputs)
            except RuntimeError as error:
                raise ValueError(str(error)) from error

        def retrieve(label, reference, phase):
            receipt = call_tool(self.core, f"{run}-{phase}-{label}", run, "artifact.read.v1", reference)
            result = receipt["result"]
            payload = result["content"].encode("utf-8")
            if (result["reference"] != reference or len(payload) != reference["size"]
                or hashlib.sha256(payload).hexdigest() != reference["sha256"]):
                raise ValueError("retained evidence differs for " + label)
            return receipt

        def retain(client, label, content):
            return call_tool(client, f"{run}-{label}", run, "artifact.put.v1", {
                "content":content, "sha256":hashlib.sha256(content.encode("utf-8")).hexdigest(),
            })["result"]

        copies = {}
        for label, reference in (("patch", patch), ("regression", regression)):
            receipt = retrieve(label, reference, "before")
            copies[label] = retain(api, label, receipt["result"]["content"])

        disposable_builds = {}
        for purpose in ("owned", "neighbor"):
            ident = f"{run}-{purpose}"
            job = api.call("PUT", "/jobs/" + ident,
                           {"job_type":"ascin.maintenance.v1", "receiver":"ascin.coordination"})
            if job["source_commits"]["coordination-source"] != deployed["commit"]:
                raise ValueError("disposable build selected a different source pin")
            receipt = call_tool(api, ident, ident, "coordination.build.v1")
            result = receipt.get("result") or {}
            if (receipt["artifact_sha256"] != artifact or receipt["job"]["id"] != ident
                or result.get("scratch_owned") is not True or result.get("commit") != deployed["commit"]):
                raise ValueError("disposable build did not retain the exact installed artifact and owned scratch")
            disposable_builds[purpose] = receipt

        lineage = {"issue":case["issue"], "verification":verification,
                   "publication":deployed["publication_receipt"], "deployment":work["input"]["deployment_receipt"],
                   "release":release_id, "build":build["id"], "check":check["id"], "review":review["id"],
                   "baseline":baseline, "patch":patch, "regression":regression,
                   "commit":deployed["commit"], "generation":deployed["generation"],
                   "artifact_sha256":artifact, "disposable_builds":disposable_builds}
        # Keep the receiver-scoped deployment receipt in the lineage. Only case-scoped
        # evidence is handed off to the Acceptor.
        attempt = digest(verification)[:8]
        retained = retain(self.core, f"{attempt}-retained", encode(lineage))
        evidence = (retained["invocation"], lineage["publication"], build["id"], check["id"],
                    release_id, review["id"], baseline, patch["invocation"], regression["invocation"])
        for ident in evidence:
            self.core.call("PUT", f"/handoffs/{identifier(ident)}/flow-acceptor", {})

        with tempfile.TemporaryDirectory(prefix=run + "-", dir=host) as fixture:
            try:
                result = subprocess.run([host/"artifacts"/artifact, "disposable-scratch-probe"],
                                        input=encode(artifact), text=True, cwd=fixture, check=True,
                                        capture_output=True, timeout=30)
            except subprocess.CalledProcessError as error:
                raise ValueError("installed missing-evidence probe failed: " + error.stderr.strip()[-400:]) from error
        negative = json.loads(result.stdout)
        if (negative.get("missing_evidence_refused") is not True
            or negative.get("missing_evidence_scratch_preserved") is not True
            or not negative.get("refusal", "").startswith("retained build artifact unavailable:")):
            raise ValueError("installed probe did not refuse the fixture's missing evidence")

        cleanup = api.call("PUT", route, {
            "host":str(host), "verification":run, "publication":lineage["publication"],
            "release":release_id, "generation":deployed["generation"], "commit":deployed["commit"],
            "artifact_sha256":artifact, **copies,
        })
        owned = disposable_builds["owned"]["id"]
        if (cleanup["state"] != "removed" or cleanup["build"] != owned
            or cleanup["other_build"] != disposable_builds["neighbor"]["id"]
            or cleanup["artifact_sha256"] != artifact or cleanup["owned_scratch_before"] is not True
            or cleanup["owned_scratch_after"] is not False or cleanup["other_scratch_preserved"] is not True):
            raise ValueError("installed cleanup did not observe removal of only the settled case build target")

        artifact_path = route + "/" + identifier(owned)
        request = Request(api.url + artifact_path, headers={"Authorization":"Bearer "+api.token})
        with api.http.open(request, timeout=30) as retrieved:
            retrieved_digest = hashlib.file_digest(retrieved, "sha256").hexdigest()
        if retrieved_digest != artifact:
            raise ValueError("post-cleanup build download differs from its retained digest")
        post = {label:retrieve(label, reference, "after")["id"] for label, reference in
                (("patch", patch), ("regression", regression), ("retained", retained))}
        for ident in post.values():
            self.core.call("PUT", f"/handoffs/{identifier(ident)}/flow-acceptor", {})
        _, serving = self.inspect(host, deployed)
        if serving["generation"] != deployed["generation"]:
            raise ValueError("disposable generation changed during the scratch probe")

        proof = retain(self.core, f"{attempt}-proof", encode({
            **lineage, "retained":retained,
            "proof":{"cleanup":cleanup, "missing_evidence":negative, "receipt_reads_after_cleanup":post,
                     "build_download_after_cleanup":{"path":artifact_path, "sha256":retrieved_digest}},
        }))
        self.core.call("PUT", f"/handoffs/{identifier(proof['invocation'])}/flow-acceptor", {})
        return proof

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
                return (value.replace("{run}", run).replace("{commit}", deployed["commit"])
                        .replace("{release}", deployed["release"]).replace("{artifact}", deployed["artifact_sha256"]))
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
        result = {**deployed,"generation":state["generation"],"api_evidence":receipts}
        if target == "disposable":
            record, candidate = reviewed_candidate(self.core, deployed["publication_receipt"], allow_preflight=True)
            case = self.occurrence(record)
            if case["issue"] == SCRATCH_CLEANUP_ISSUE:
                if state["generation"] != deployed["generation"]:
                    raise ValueError("scratch acceptance requires the generation settled by Deploy")
                result["scratch_probe"] = self.scratch_cleanup_probe(api, host, work, deployed, candidate, case)
        return result

    def run(self, work):
        if work["tool"].startswith("maintenance.batch-"):
            if self.batch is None:
                raise ValueError("native receiver has no enrolled batch policy")
            return self.batch.run(work)
        if self.batch and self.batch.side == "production":
            raise ValueError("production batch receiver cannot run individual deployments")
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
    parser.add_argument("--disposable-policy", type=Path)
    parser.add_argument("--batch-side", choices=("disposable","production"))
    parser.add_argument("--batch-policy", type=Path)
    parser.add_argument("--batch-ledger", type=Path, help="shared protected directory for prepared batch plans")
    args=parser.parse_args()
    if bool(args.batch_side) != bool(args.batch_policy) or bool(args.batch_side) != bool(args.batch_ledger):
        parser.error("configure the batch side, policy and ledger together")
    if args.batch_side=="production" and args.disposable_policy:
        parser.error("the production batch receiver cannot sign individual disposable releases")
    os.umask(0o077)
    import fcntl
    core=Client(args.core,os.environ["ASCIN_NATIVE_CONTROL_TOKEN"])
    receiver=Client(args.core+"/receivers/"+args.receiver,os.environ["ASCIN_RECEIVER_TOKEN"])
    hosts = {"disposable": args.disposable.resolve(), "production": args.production.resolve()}
    preparation = None
    if args.disposable_policy:
        clients = [core] + [Client(args.core, os.environ[name]) for name in
                           ("ASCIN_NATIVE_BUILDER_TOKEN", "ASCIN_NATIVE_TESTER_TOKEN", "ASCIN_NATIVE_DEPLOYER_TOKEN")]
        preparation = DisposablePreparation(read(args.disposable_policy), hosts["disposable"], hosts["production"], clients)
    targets = NativeTargets(core, hosts, args.approvals, preparation)
    if args.batch_side:
        from native_batch import BatchTargets
        targets.batch = BatchTargets(targets,args.batch_side,read(args.batch_policy),args.batch_ledger.resolve())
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
