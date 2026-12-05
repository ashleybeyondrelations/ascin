"""Deliver signed Ascin releases and verify the installed API through an enrolled receiver."""
import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request
from zipfile import ZipFile

from fresh_disposable import CapacityUnavailable, Pool, ResetPending
import handoff_rehearsal as rehearsal
import installed_checks as installed
import regression_selection as regression
import migration_package as migrations
from ascin_flow import Client, SCRATCH_CLEANUP_ISSUE, digest, encode
from native_release import ReleaseCheckFailed, invoke, prepare, reviewed_candidate, reviewed_schema, snapshot_input
import runtime_install as runtime
from slot_runtime import SlotRuntime


from git_publication import PublicationPending


class ReconciliationRequired(ValueError):
    """Activation evidence needs a fresh inspected recovery decision."""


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


def assignment_control(assignment):
    """Use the admitted receiver control context, never model-facing summaries."""
    inline = json.loads(assignment["instructions"])
    if not isinstance(inline, dict):
        raise ValueError("assignment instructions are not an object")
    if "individual_context" in assignment or set(inline) == {"job", "task", "context"}:
        ident = assignment.get("id")
        control = assignment.get("individual_context")
        if (not isinstance(ident, str) or not isinstance(control, dict)
                or inline.get("job") != assignment.get("job") or inline.get("job") != "work-" + ident
                or inline.get("context") != {"section":"reviewed/assignment-" + ident + "/catalog", "revision":1}):
            raise ValueError("missing or mismatched admitted individual control context")
        return control
    return inline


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


def reconcile_selected_baseline(core, coordinator, host, expected):
    """Retain an enrolled host's signed baseline without inventing tool history."""
    release_id = expected["release"]

    def verify_serving(config, selected):
        # The launcher signs its enrolled host label. Core reports the stable
        # identity from the selected dataset, which can differ from that label.
        database = host/"datasets"/identifier(selected["dataset_id"])/"coordination.sqlite"
        try:
            with closing(sqlite3.connect(database.resolve().as_uri()+"?mode=ro", uri=True, timeout=5)) as db:
                core_identity, = db.execute("SELECT id FROM hub_identity").fetchone()
        except (sqlite3.Error, TypeError) as error:
            raise ValueError("selected baseline has no readable Core identity") from error
        api = Client("http://127.0.0.1:"+str(config["port"]), (host/"service.token").read_text().strip())
        serving = api.call("GET", "/hub")
        if serving["draining"] or any(serving[key] != value for key,value in {
                "hub":core_identity, "release":release_id, "generation":selected["generation"],
                "schema_version":selected["schema_version"], "dataset":selected["dataset_id"]}.items()):
            raise ValueError("signed baseline is not the serving target")

    def check(record):
        manifest = record["manifest"]
        sha = hashlib.sha256(encode(manifest).encode()).hexdigest()
        if (record["release_id"] != release_id or record["manifest_sha256"] != sha
                or manifest["artifact_sha256"] != expected["artifact_sha256"]
                or manifest["schema_version"] != expected["schema_version"]
                or (expected.get("manifest_sha256") is not None and expected["manifest_sha256"] != sha)
                or not any(row["state"] == "succeeded"
                    and row["evidence"].get("manifest_sha256") == sha
                    and row["evidence"].get("artifact_sha256") == expected["artifact_sha256"]
                    for row in record["validations"])):
            raise ValueError("baseline publication or matching smoke evidence differs")
        return record
    def restage_verified(record):
        # Registry custody survives dataset switches; artifact storage belongs to
        # the currently selected dataset and must be rechecked on every replay.
        journal = read(host/"journal.json")
        selected = journal["selected"]
        config = read(host/"host.json")
        if (journal["pending"] or not selected or selected["release_id"] != release_id
                or any(selected[key] != expected[key] for key in
                       ("generation", "artifact_sha256", "schema_version", "dataset_id"))
                or selected["manifest_sha256"] != record["manifest_sha256"]
                or selected["host_id"] != config["host_id"] or journal["hub_id"] != config["hub_id"]):
            raise ValueError("verified baseline differs from the selected target")
        verify_serving(config, selected)
        artifact = expected["artifact_sha256"]
        if not re.fullmatch(r"[0-9a-f]{64}", artifact) or not os.access(host/"artifacts"/artifact, os.X_OK):
            raise ValueError("baseline executable is unavailable")
        with (host/"artifacts"/artifact).open("rb") as executable:
            if hashlib.file_digest(executable, "sha256").hexdigest() != artifact:
                raise ValueError("verified baseline executable changed")
        coordinating = read(coordinator/"journal.json")
        if coordinating["pending"] or not coordinating["selected"]:
            raise TimeoutError("wait for coordinating dataset selection")
        destination = coordinator/"datasets"/identifier(coordinating["selected"]["dataset_id"])/"artifacts"/artifact
        install_staged_file(host/"artifacts"/artifact, destination, artifact)
        if not os.access(destination, os.X_OK):
            raise ValueError("coordinating baseline executable lost its permissions")
        if read(host/"journal.json") != journal or read(coordinator/"journal.json") != coordinating:
            raise TimeoutError("baseline selection changed during artifact reconciliation")
        return record
    try:
        retained = core.call("GET", "/releases/"+identifier(release_id))
    except HTTPError as error:
        if error.code != 404:
            raise
    else:
        return restage_verified(check(retained))
    journal = read(host/"journal.json")
    selected = journal["selected"]
    config = read(host/"host.json")
    if (journal["pending"] or not selected or selected["release_id"] != release_id
            or any(selected[key] != expected[key] for key in
                   ("generation", "artifact_sha256", "schema_version", "dataset_id"))
            or selected["host_id"] != config["host_id"] or journal["hub_id"] != config["hub_id"]):
        raise ValueError("signed baseline differs from the enrolled selected target")
    transactions = [(ident,tx) for ident,tx in journal["transactions"].items()
                    if tx["phase"] == "confirmed" and tx["target"] == selected]
    if len(transactions) != 1:
        raise ValueError("baseline requires one confirmed signed host transaction")
    ident, tx = transactions[0]
    document, signature = host/"approvals"/(identifier(ident)+".json"), host/"approvals"/(ident+".sig")
    raw = document.read_bytes()
    approval = json.loads(raw)
    signer = hashlib.sha256((host/"approval.pub").read_bytes()).hexdigest()
    approval_sha = hashlib.sha256(raw).hexdigest()
    if (tx["approval"] != approval or tx["approval_sha256"] != approval_sha
            or tx["signer_sha256"] != signer or approval["transaction_id"] != ident
            or approval["host_id"] != config["host_id"] or approval["hub_id"] != config["hub_id"]
            or approval["release_id"] != release_id or approval["dataset_id"] != selected["dataset_id"]
            or approval["manifest_sha256"] != selected["manifest_sha256"]
            or approval["version"] != 1 or approval["action"] not in ("activate", "rollback", "takeover")
            or approval["expected_generation"] + 1 != selected["generation"]
            or selected.get("release_evidence_sha256", approval["release_evidence_sha256"]) != approval["release_evidence_sha256"]):
        raise ValueError("baseline approval no longer matches its signed transaction")
    subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", host/"approval.pub",
                    "-rawin", "-in", document, "-sigfile", signature],
                   check=True, capture_output=True, timeout=5)
    evidence_sha = approval["release_evidence_sha256"]
    if not re.fullmatch(r"[0-9a-f]{64}", evidence_sha):
        raise ValueError("invalid baseline release evidence digest")
    evidence = (host/"releases"/(evidence_sha+".json")).read_bytes()
    if hashlib.sha256(evidence).hexdigest() != evidence_sha:
        raise ValueError("signed baseline release evidence changed")
    record = check(json.loads(evidence))
    if record["manifest_sha256"] != approval["manifest_sha256"]:
        raise ValueError("signed baseline manifest differs")
    verify_serving(config, selected)
    artifact = expected["artifact_sha256"]
    if not re.fullmatch(r"[0-9a-f]{64}", artifact) or not os.access(host/"artifacts"/artifact, os.X_OK):
        raise ValueError("baseline executable is unavailable")
    with (host/"artifacts"/artifact).open("rb") as executable:
        if hashlib.file_digest(executable, "sha256").hexdigest() != artifact:
            raise ValueError("signed baseline executable changed")
    coordinating = read(coordinator/"journal.json")
    if coordinating["pending"] or not coordinating["selected"]:
        raise TimeoutError("wait for coordinating dataset selection")
    destination = coordinator/"datasets"/identifier(coordinating["selected"]["dataset_id"])/"artifacts"/artifact
    install_staged_file(host/"artifacts"/artifact, destination, artifact)
    fields = {"record":record,"provenance":{
        "host_id":config["host_id"],"hub_id":config["hub_id"],"transaction_id":ident,
        "generation":selected["generation"],"approval_sha256":approval_sha,
        "release_evidence_sha256":evidence_sha,"signer_sha256":signer}}
    kind = "signed-release-baseline"
    core.call("PUT", "/kinds/"+kind+"/1", {"writer_role":"deployer.v1", "expected_default":None,
        "schema":{"type":"object","properties":{"record":{"type":"object"},
        "provenance":{"type":"object"}},"required":["record","provenance"],"additionalProperties":False}})
    object_id = "release-base-"+hashlib.sha256(release_id.encode()).hexdigest()[:48]
    try:
        core.call("PUT", "/objects/"+object_id, {"kind":kind,"schema_revision":1,
            "expected_revision":0,"fields":fields})
    except HTTPError as error:
        if error.code != 409:
            raise
        retained = core.call("GET", "/objects/"+object_id)
        if (retained["kind"],retained["schema_revision"],retained["revision"],retained["owner"],retained["fields"]) != (
                kind,1,1,"operator",fields):
            raise ValueError("baseline custody conflicts with existing evidence")
    if read(host/"journal.json") != journal or read(coordinator/"journal.json") != coordinating:
        raise TimeoutError("baseline selection changed during reconciliation")
    return check(core.call("GET", "/releases/"+identifier(release_id)))


def deliver_staged_file(controller, mirror, host, folder, name, digest):
    """Deliver the stage receipt's file directly from its enrolled controller."""
    destination = host/folder/name
    source = controller/folder/name
    if not source.is_file():
        source = mirror/folder/name
    try:
        install_staged_file(source, destination, digest)
    except FileNotFoundError as error:
        raise TimeoutError(f"waiting for staged {folder}/{name} from the enrolled controller") from error
    except ValueError as error:
        raise ValueError(f"staged {folder}/{name} differs from its release receipt") from error
    if folder == "artifacts" and not os.access(destination, os.X_OK):
        raise ValueError(f"staged executable {name} lost its executable permissions")


def launcher_selection(host):
    path = host/"launcher-selection.json"
    return read(path) if path.exists() else {"generation":0,"pending":None,"default":None,"trials":{}}


def compatible_launcher(host, current, target):
    selection = launcher_selection(host)
    if selection.get("pending"):
        raise TimeoutError("wait for the enrolled launcher trial to settle")
    selected = selection["default"]
    if selected is None:
        return None
    if not isinstance(selected,str) or not re.fullmatch(r"[0-9a-f]{64}",selected):
        raise ValueError("invalid selected launcher digest")
    bundle = host/"launchers"/selected
    if (bundle/"archive.sha256").read_text().strip() != selected:
        raise ValueError("installed launcher differs from its selection")
    supports = read(bundle/"launcher.json")["coordinator_schemas"]
    return selected if current in supports and target in supports else None


def prepare_disposable_launcher(core, host, staging, key, publication, commit, current, target, *, controller=None):
    run = "disposable-launcher-" + digest(publication)[:26]
    selected = compatible_launcher(host, current, target)
    if selected is not None:
        previous = launcher_selection(host)["trials"].get(run)
        if previous and previous["phase"] == "confirmed" and previous["approval"]["launcher_sha256"] == selected:
            return {"launcher_sha256":selected,"trial":run,"build":run+"-build","stage":run+"-stage"}
        return {"launcher_sha256":selected}
    job = core.call("PUT", "/jobs/" + run, {"receiver":"ascin.coordination",
                    "job_type":"ascin.launcher-release.v1","candidate":publication})
    if job["source_commits"]["coordination-source"] != commit:
        raise ValueError("launcher build selected different source from the reviewed release")
    core.call("PUT", "/jobs/" + run + "-stage", {"receiver":"ascin.coordination",
              "job_type":"ascin.deployment.v1"})
    try:
        built = invoke(core, run + "-build", run, "launcher.build.v1")
        staged = invoke(core, run + "-stage", run + "-stage", "release.stage.v1", {"publication":built["id"]})
    except RuntimeError as error:
        raise installed.HandoffError("Deployer", f"Could not stage the reviewed disposable launcher. {error}") from error
    artifact = staged["result"]["artifact_sha256"]
    if not re.fullmatch(r"[0-9a-f]{64}", artifact) or artifact != built["artifact_sha256"]:
        raise ValueError("staged launcher differs from the reviewed build")
    deliver_staged_file(controller or staging, staging, host, "launcher-artifacts", artifact, artifact)
    archive = host/"launcher-artifacts"/artifact
    with archive.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != artifact:
            raise ValueError("launcher archive differs from its stage receipt")
        stream.seek(0)
        with ZipFile(stream) as bundle:
            if bundle.getinfo("launcher.json").file_size > 65536:
                raise ValueError("launcher manifest exceeds its allowed size")
            manifest = json.loads(bundle.read("launcher.json"))
    if any(schema not in manifest["coordinator_schemas"] for schema in (current,target)):
        raise installed.HandoffError("Coder", f"Reviewed launcher must support schemas {current} and {target}.")
    selection = launcher_selection(host)
    saved = selection["trials"].get(run)
    config = read(host/"host.json")
    approval = {"action":"launcher.activate.v1","transaction_id":run,"launcher_sha256":artifact,
                "expected_generation":selection["generation"],"host_id":config["host_id"],"hub_id":config["hub_id"]}
    if saved:
        if saved["approval"]["launcher_sha256"] != artifact:
            raise ValueError("launcher trial belongs to a different reviewed package")
        approval = saved["approval"]
    with tempfile.TemporaryDirectory(dir=host) as directory:
        doc, sig = Path(directory)/"approval.json", Path(directory)/"approval.sig"
        doc.write_text(encode(approval))
        subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",key,"-in",doc,"-out",sig],
                       check=True,timeout=5)
        trial = subprocess.run(["/usr/bin/python3","-B",host/"bootstrap"/"launcher_bootstrap.py",host,
                                "upgrade",doc,sig],check=True,capture_output=True,text=True,timeout=60)
    outcome = json.loads(trial.stdout)
    if outcome["phase"] == "waiting":
        raise TimeoutError("the enrolled disposable launcher trial is pending")
    if outcome["phase"] != "confirmed" or compatible_launcher(host,current,target) != artifact:
        raise installed.HandoffError("Deployer", "Disposable launcher trial failed: " + outcome.get("detail","missing confirmation"))
    return {"launcher_sha256":artifact,"trial":run,"build":built["id"],"stage":staged["id"]}


def managed_hints_policy(config):
    if (not isinstance(config,dict) or set(config) != {"credential_file","source_path"}
            or not isinstance(config["credential_file"],str) or not Path(config["credential_file"]).is_absolute()
            or not isinstance(config["source_path"],str)
            or any(part in ("",".","..") or not re.fullmatch(r"[A-Za-z0-9_.-]+",part)
                   for part in config["source_path"].split("/"))):
        raise ValueError("managed fixture needs an enrolled participant credential and fixed source path")
    return config


def managed_hints(api, config, deployed, issue):
    config = managed_hints_policy(config)
    from vm_slot import Target
    fixture = (api.managed_fixture() if isinstance(api, Target) else
               Client(api.url,Path(config["credential_file"]).read_text().strip()))
    prefix = "managed-hints-" + digest([issue,deployed["release"],deployed["generation"],
                                        deployed["artifact_sha256"]])[:28]
    kind = "ascin.development.v1"
    origin = prefix + "-scope"
    binding = {"job_type":kind,"receiver":"ascin.coordination"}
    scope = fixture.call("PUT", "/jobs/" + origin, binding)
    commit = deployed["commit"]
    if scope["source_commits"]["coordination-source"] != commit:
        raise ValueError("managed fixture opened outside the installed source pin")
    base = {"source_set":scope["source_set"],"role":"coordination-source",
            "path":config["source_path"],"commit":commit}
    hints = [{**base,"start_line":line,"end_line":line} for line in (2,1)]
    hinted, unhinted = prefix + "-hinted", prefix + "-empty"
    inputs = {"job":hinted,"start_here":hints}
    first = invoke(fixture,prefix+"-open",origin,"job.open.v1",inputs)
    again = invoke(fixture,prefix+"-retry",origin,"job.open.v1",inputs)
    empty = invoke(fixture,prefix+"-plain",origin,"job.open.v1",{"job":unhinted})
    readback = fixture.call("GET","/jobs/" + hinted)
    observed_empty = fixture.call("GET","/jobs/" + unhinted)
    def matches(job, ident):
        return job["id"] == ident and job["source_commits"]["coordination-source"] == commit
    return (
        {"ordered_readback":matches(readback,hinted) and readback == first["result"]
                            and readback.get("start_here") == hints,
         "identical_retry":again["result"] == first["result"],
         "unhinted_open":matches(observed_empty,unhinted) and observed_empty == empty["result"]
                         and observed_empty.get("start_here",[]) == []},
        {"job":hinted,"unhinted_job":unhinted,"receipts":[first["id"],again["id"],empty["id"]]},
    )


class DisposablePreparation:
    def __init__(self, policy, host, production, clients, *, scripted_worker=None):
        self.policy, self.host, self.clients = policy, host, clients
        self.production = production
        self.scripted_worker = scripted_worker
        self.staging = Path(policy["staging_root"]).resolve()
        self.key = Path(policy["approval_key"]).resolve()
        self.installed_reads = policy.get("installed_reads", {})
        for name, entry in self.installed_reads.items():
            if name == installed.MANAGED_HINTS:
                managed_hints_policy(entry)
                continue
            if name == installed.MANIFEST_HISTORY:
                if entry != {"prepare": True} or type(entry.get("prepare")) is not bool:
                    raise ValueError("manifest history fixture requires automatic preparation")
                continue
            if (not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9.-]{0,63}", name)
                    or name in ("hub.field.v1", "fixture.job-open.v1")
                    or not isinstance(entry, dict) or set(entry) != {"path", "fields"}
                    or not isinstance(entry["path"], str)
                    or not re.fullmatch(r"/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", entry["path"])
                    or not isinstance(entry["fields"], list) or not entry["fields"]
                    or not all(isinstance(field, str) and field for field in entry["fields"])):
                raise ValueError("installed_reads must enroll fixed local GET paths and allowed result fields")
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
        self.pool = Pool(policy["fresh_pool"],host,production,Path(config["repository"]).resolve(strict=True)) if policy.get("fresh_pool") else None

    def fresh_host(self, issue, publication, slot=None):
        return self.pool.reserve(issue, publication, expected_slot=slot)

    def fresh_package(self, issue, publication, receipt, schema, previous, attempt):
        host = self.fresh_host(issue,publication)
        stage = prepare(*self.clients,publication,schema,None,attempt=attempt)
        if stage["artifact_sha256"] != receipt["artifact_sha256"] or stage["commit"] != receipt["commit"]:
            raise ValueError("fresh release differs from the independently reviewed build")
        launcher = prepare_disposable_launcher(self.clients[0],self.host,self.staging,self.key,
                    publication,receipt["commit"],previous["schema_version"],schema,controller=self.production)
        self.pool.stage_launcher(host,launcher["launcher_sha256"])
        self.transfer_staged(stage,host)
        guest = self.pool.vm(host)
        if guest:
            database_sha = guest.initialize(self.pool.repository, receipt["commit"], stage["artifact_sha256"],
                                            launcher["launcher_sha256"], schema,
                                            **({"scripted_worker":self.scripted_worker}
                                               if getattr(self,"scripted_worker",None) else {}))
        else:
            database_sha = self.pool.initialize(host,stage["artifact_sha256"],schema)
        stage["fresh_target"] = host.name
        stage["launcher"] = launcher
        return stage,database_sha,host

    def transfer_staged(self, stage, host=None):
        host = host or self.host
        evidence, artifact = stage["release_evidence_sha256"], stage["artifact_sha256"]
        if any(not isinstance(value,str) or not re.fullmatch(r"[0-9a-f]{64}",value)
               for value in (evidence,artifact)):
            raise ValueError("invalid staged release or artifact digest")
        for folder, name, checksum in (("artifacts",artifact,artifact),
                                      ("releases",evidence+".json",evidence)):
            deliver_staged_file(self.production, self.staging, host, folder, name, checksum)

    def migration_inspection(self, publication, candidate, case):
        journal = read(self.host/"journal.json")
        selected = journal["selected"]
        if journal["pending"] or not selected:
            raise TimeoutError("waiting for a confirmed disposable migration baseline")
        if (selected["host_id"], journal["hub_id"]) != (self.policy["host_id"], self.policy["hub_id"]):
            raise ValueError("migration baseline differs from the enrolled disposable")
        baseline = {key:selected[key] for key in ("schema_version","generation","artifact_sha256","dataset_id")}
        baseline["release"] = selected["release_id"]
        baseline["commit"] = selected.get("commit")
        schema = reviewed_schema(self.clients[0], publication, candidate)
        target = schema["schema_version"]
        if target < baseline["schema_version"]:
            raise ValueError("the reviewed build would downgrade the disposable schema")
        release = reconcile_selected_baseline(self.clients[0], self.production, self.host, baseline)
        manifest = release["manifest"]
        if (manifest["artifact_sha256"],manifest["schema_version"],release["manifest_sha256"]) != (
                baseline["artifact_sha256"],baseline["schema_version"],selected["manifest_sha256"]):
            raise ValueError("confirmed disposable selection differs from its published release")
        baseline["commit"] = manifest["source"]["commit"]
        repository = read(self.host/"host.json")["repository"]
        package = migrations.candidate_package(repository, candidate["commit"], target, [baseline])
        start, = package["starts"]
        expected = [step["id"] for step in start["scripts"]]
        if schema["migration_catalog"] != [*start["applied"], *expected]:
            raise ValueError("Git migration scripts differ from the reviewed executable catalog")
        if expected and self.policy.get("allow_reviewed_migrations") is not True and not set(expected) <= set(
                self.policy.get("allowed_migrations", [])):
            raise ValueError("the disposable receiver has not enrolled the reviewed migration operations")
        return {"issue":case["issue"], "definition":case["definition"], "build":publication,
                "candidate":schema, "baseline":baseline, "changes_schema":bool(expected),
                **({"package":package} if expected else {})}

    def rehearse_migration(self, publication, inspection, plan, attempt):
        package = inspection["package"]
        migrations.verify_plan(package, plan)
        baseline = inspection["baseline"]
        snapshot = snapshot_input(self.production,self.host,
            "individual-"+digest([publication,baseline["release"],baseline["generation"],attempt])[:28],
            expected=baseline)
        path = migrations.paths(package)[baseline["release"]]
        try:
            stage = prepare(*self.clients,publication,package["schema_version"],baseline,
                            attempt=attempt,migrations=path,snapshot=snapshot)
        except RuntimeError as error:
            raise installed.HandoffError("Migrator", str(error)) from error
        release = self.clients[0].call("GET", "/releases/" + identifier(stage["publication"]))
        manifest = release["manifest"]
        expected = {"from_schema":baseline["schema_version"],"to_schema":package["schema_version"],
                    "applied_migrations":path}
        evidence = next((item for item in reversed(release["rehearsals"])
            if item["state"] == "succeeded"
            and item["evidence"]["manifest_sha256"] == release["manifest_sha256"]
            and item["evidence"]["artifact_sha256"] == inspection["candidate"]["artifact_sha256"]
            and item["evidence"]["previous_release"] == baseline["release"]
            and item["evidence"]["migration"] == expected
            and (not snapshot or item["evidence"]["snapshot"] == snapshot+".sqlite")
            and item["evidence"]["recovery"]["strategy"] == package["recovery"]), None)
        if (not evidence or manifest["source"]["commit"] != package["commit"]
                or stage["commit"] != package["commit"] or stage["artifact_sha256"] != manifest["artifact_sha256"]):
            raise ValueError("the migration did not retain a rehearsal bound to this build and starting dataset")
        return {"package":package, "intent":plan["intent"], "rehearsal":evidence["invocation"], "stage":stage}

    def package(self, directory, publication, receipt, issue, *, attempt=None, checks=None, raw_recipe=None,
                migration=None, migration_link=None):
        config = self.policy
        journal = read(self.host/"journal.json")
        previous = journal["selected"]
        if journal["pending"] or not previous:
            raise TimeoutError("waiting for a confirmed disposable baseline")
        if (previous["host_id"], journal["hub_id"]) != (config["host_id"], config["hub_id"]):
            raise ValueError("disposable baseline differs from the enrolled policy")
        schema_proof = None
        fresh = bool(checks and self.pool)
        if checks:
            try:
                schema_proof = reviewed_schema(self.clients[0], publication, receipt)
            except RuntimeError as error:
                raise installed.HandoffError("Deployer", f"Could not observe the reviewed executable schema. {error}") from error
            schema = schema_proof["schema_version"]
            migrations = requests = None
            if not fresh and schema < previous["schema_version"]:
                raise installed.HandoffError("Deployer", "The reviewed build would downgrade the disposable schema.")
            if not fresh and schema != previous["schema_version"] and migration is None:
                paths = config.get("migration_paths", {})
                migrations = paths.get(previous["release_id"])
                if migrations is None:
                    catalog = schema_proof.get("migration_catalog")
                    allowed = config.get("allowed_migrations")
                    if (isinstance(catalog,list) and len(catalog) == schema and isinstance(allowed,list)
                            and all(isinstance(item,str) for item in catalog)):
                        proposed = catalog[previous["schema_version"]:]
                        if all(item in allowed for item in proposed):
                            migrations = proposed
                if not isinstance(migrations,list) or not migrations:
                    raise installed.HandoffError("Deployer",
                        f"Migrator must prepare the path from {previous['release_id']} at schema {previous['schema_version']} to {schema}.")
        else:
            recipe = config["cases"].get(issue, config.get("default"))
            if not recipe:
                raise ValueError("no enrolled disposable acceptance probe for this case")
            schema = recipe["schema_version"]
            if type(schema) is not int or schema < previous["schema_version"]:
                raise ValueError("disposable policy requires a supported target schema")
            migrations = recipe.get("migration_paths", {}).get(previous["release_id"]) if schema != previous["schema_version"] else None
            if schema != previous["schema_version"] and not migrations:
                raise ValueError("Migrator must enroll a path from the exact disposable release")
            requests = recipe["requests"]
            if not isinstance(requests, list) or not requests:
                raise ValueError("automatic disposable activation requires a registered acceptance probe")
        changes_schema = not fresh and schema != previous["schema_version"]
        artifact = receipt["artifact_sha256"]
        if not receipt.get("build") or not re.fullmatch(r"[0-9a-f]{64}", artifact):
            raise ValueError("expected the retained preflight artifact digest")
        snapshot=None
        if changes_schema and migration is None:
            snapshot=snapshot_input(self.production,self.host,
                                    "individual-"+digest([publication,previous["release_id"],previous["generation"]])[:28])
        host, database_sha = self.host,None
        try:
            if fresh:
                stage,database_sha,host = self.fresh_package(issue,publication,receipt,schema,previous,attempt)
            elif migration:
                stage = migration["stage"].copy()
            else:
                options = {"attempt":attempt} if attempt else {}
                if migrations:
                    options.update(migrations=migrations,snapshot=snapshot)
                stage = prepare(*self.clients,publication,schema,
                    {"release":previous["release_id"],"schema_version":previous["schema_version"]},**options)
        except RuntimeError as error:
            raise ValueError(str(error)) from error
        if stage["artifact_sha256"] != artifact or stage["commit"] != receipt["commit"]:
            raise ValueError("prepared release differs from the independent review and build")
        if schema_proof:
            if stage["schema_version"] != schema_proof["schema_version"]:
                raise ValueError("prepared release used a different schema than the reviewed build")
            stage["schema_observation"] = schema_proof
            if changes_schema:
                stage["launcher"] = prepare_disposable_launcher(self.clients[0], self.host, self.staging,
                    self.key, publication, receipt["commit"], previous["schema_version"], schema,
                    controller=self.production)
        if migration:
            stage["migration_package"] = {key:migration[key] for key in ("package","intent","rehearsal")}
        self.transfer_staged(stage,host)
        transaction = [publication,migration_link] if migration_link else publication
        signed = {
            "version": 1, "action": "activate", "transaction_id": "test-" + digest(transaction)[:40],
            "host_id": config["host_id"], "hub_id": config["hub_id"],
            "expected_generation": previous["generation"], "release_id": stage["publication"],
            "manifest_sha256": stage["manifest_sha256"], "release_evidence_sha256": stage["release_evidence_sha256"],
            "dataset_id": previous["dataset_id"],
        }
        if database_sha:
            signed.update(host_id=host.name,hub_id=host.name,expected_generation=0,
                          dataset_id="fresh",dataset_sha256=database_sha)
        if "launcher" in stage:
            signed["required_launcher_sha256"] = stage["launcher"]["launcher_sha256"]
        if changes_schema:
            signed["dataset_id"]="individual-data-"+digest(publication)[:32]
            signed["drain_seconds"]=config.get("drain_seconds",30)
        directory.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=directory.parent) as scratch:
            package = Path(scratch)/"package"
            package.mkdir()
            (package/"stage.json").write_text(encode(stage))
            if checks:
                (package/"installed-checks.json").write_text(encode(checks))
                if raw_recipe is not None:
                    (package/"recipe.json").write_bytes(raw_recipe)
            else:
                (package/"probe.json").write_text(encode({"artifact_sha256": artifact, "requests": requests}))
            doc = package/"disposable.json"
            doc.write_text(encode(signed))
            subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", self.pool.key if database_sha else self.key,
                            "-in", doc, "-out", package/"disposable.sig"], check=True, timeout=5)
            package.rename(directory)


class NativeTargets:
    def __init__(self, core, hosts, approvals, disposable=None, *, receiver=None):
        self.core = core
        self.hosts = hosts
        self.approvals = approvals
        self.disposable = disposable
        self.receiver = receiver
        self.rehearsal = None
        self.batch = None
        self.delivery_db = None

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

    def vm(self, host):
        pool = getattr(getattr(self, "disposable", None), "pool", None)
        return pool.vm(host) if pool is not None and hasattr(pool, "vm") else None

    def runtime(self, host, hub):
        return self.vm(host) or SlotRuntime(host, hub)

    def registry(self, host, control, state, checks):
        if guest := self.vm(host):
            return guest.rpc("registry", state, checks)
        from utility_enrollment import prepare_registry
        return prepare_registry(host, control, state, checks)

    def inspect(self, host, expected):
        if guest := self.vm(host):
            if (("disposable_vm" in expected or expected.get("fresh_target"))
                    and expected.get("disposable_vm") != guest.verify_instance()):
                raise ValueError("installed evidence belongs to a different disposable instance")
            # Custody is checked at the host boundary. The guest verifies its
            # serving release and binary without opening the host's pool.
            serving = {key: value for key, value in expected.items() if key != "disposable_vm"}
            return guest, guest.rpc("inspect", serving)
        if expected.get("disposable_vm"):
            raise ValueError("installed evidence requires its original disposable reservation")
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

    def deployment_snapshot(self, host, transaction=None):
        if guest := self.vm(host):
            if guest.guest.folder.exists():
                try:
                    return guest.rpc("snapshot", transaction)
                except (OSError, ValueError, subprocess.SubprocessError):
                    pass
            return {"host":host.name, "serving":None, "selected":None}
        return self.local_snapshot(host, transaction)

    @staticmethod
    def local_snapshot(host, transaction=None):
        def selection(value):
            return {key: value[key] for key in ("release_id", "schema_version", "generation", "artifact_sha256")
                    if key in value} if isinstance(value, dict) else None

        snapshot = {"host": host.name, "serving": None, "selected": None}
        try:
            config = read(host/"host.json")
            snapshot["host"] = config["host_id"]
            api = Client("http://127.0.0.1:"+str(config["port"]),(host/"service.token").read_text().strip())
            value = api.call("GET", "/hub")
            snapshot["serving"] = {key: value[key] for key in ("hub","release","schema_version","generation","draining")}
        except (OSError, ValueError, KeyError):
            pass  # A journal selection alone cannot confirm the currently serving instance.
        try:
            journal = read(host/"journal.json")
            snapshot.update(selected=selection(journal["selected"]), pending=bool(journal["pending"]))
            if transaction:
                recorded = journal["transactions"].get(transaction, {})
                snapshot["transaction"] = {"id": transaction, "phase": recorded.get("phase"),
                                           "previous": selection(recorded.get("previous"))}
        except (OSError, ValueError, KeyError):
            pass
        return snapshot

    def track_target(self, recovery, host):
        if recovery is not None and recovery.get("host") != host:
            recovery.update(host=host, before=self.deployment_snapshot(host))

    def track_reservation(self, recovery, host, origin, publication, artifact):
        if recovery is not None:
            self.track_target(recovery, host)
            recovery["reservation"] = {"issue":origin["issue"], "definition":origin["definition"],
                                       "publication":publication, "slot":host.name, "artifact_sha256":artifact}

    def migration_case(self, work):
        if self.disposable is None or work["job"] != "flow-deployment":
            raise ValueError("migration preparation requires the enrolled disposable delivery job")
        publication = identifier(work["input"]["publication_receipt"])
        record, candidate = reviewed_candidate(self.core, publication, allow_preflight=True)
        case = self.occurrence(record)
        if (case.get("role") != "reviewer.flow.v1" or case["state"] != "succeeded"
                or case["report"]["outcome"] != "passed"):
            raise ValueError("migration preparation requires this case's independent reviewed build")
        return publication, candidate, case

    def prepare_migration(self, work):
        publication, candidate, case = self.migration_case(work)
        observed = self.disposable.migration_inspection(publication,candidate,case)
        if work["tool"] == "maintenance.inspect-migration.v1":
            return observed
        inputs = work["input"]
        inspection = self.receipt(inputs["inspection"], "maintenance.inspect-migration.v1")
        if not observed["changes_schema"] or observed != inspection:
            raise ValueError("disposable starting release or reviewed candidate changed after migration inspection")
        report = self.record(inputs["migrator_report"], "case.report.v1")
        occurrence = self.occurrence(report)
        instructions = assignment_control(self.core.call("GET", "/assignments/" + identifier(occurrence["id"])))
        if (occurrence["role"] != "migrator.flow.v1" or occurrence["issue"] != case["issue"]
                or occurrence["definition"] != case["definition"] or occurrence["state"] != "succeeded"
                or occurrence["report_id"] != report["id"] or report["result"]["outcome"] != "passed"
                or instructions["disposable_migration"]["inspection"] != inputs["inspection"]):
            raise ValueError("expected this case's settled migration plan for the inspected candidate")
        for export in occurrence["exports"]:
            if export["tool"] == "receipt.inspect.v1" and export["result"]["id"] == inputs["inspection"]:
                plan = json.loads(report["result"]["detail"])
                return {"inspection":inputs["inspection"], "migrator_report":report["id"], "build":publication,
                        **self.disposable.rehearse_migration(publication,inspection,plan,work["id"])}
        raise ValueError("Migrator did not inspect the exact migration receipt")

    def deployment_migration(self, supplied, required, origin, candidate, publication):
        if supplied is None and not required:
            return None
        if not isinstance(supplied, dict) or not {"inspection"} <= supplied.keys() <= {"inspection","rehearsal"}:
            raise installed.HandoffError("Migrator", "The inspected disposable migration package is missing.")
        inspection = self.receipt(supplied["inspection"], "maintenance.inspect-migration.v1")
        current = self.disposable.migration_inspection(publication, candidate, origin)
        if current != inspection:
            raise installed.HandoffError("Migrator", "The disposable baseline changed after migration planning.")
        if not current["changes_schema"]:
            if "rehearsal" in supplied:
                raise ValueError("same-schema delivery must use its inspected build without a migration")
            return None
        rehearsal = self.receipt(supplied.get("rehearsal"), "maintenance.rehearse-migration.v1")
        if (rehearsal["inspection"] != supplied["inspection"] or rehearsal["build"] != publication
                or rehearsal["package"] != current["package"]):
            raise installed.HandoffError("Migrator", "Rehearsal differs from the reviewed build or starting release.")
        return rehearsal

    def deploy(self, work, target, host, recovery=None):
        inputs=work["input"]
        publication_id=identifier(inputs["publication_receipt"])
        publication_record, publication = reviewed_candidate(self.core, publication_id, allow_preflight=target=="disposable")
        supplied = inputs["publication"]
        checks = supplied.get("installed_checks")
        tamper = supplied.get("rehearsal_tamper", False)
        migration_link = supplied.get("migration")
        if publication != {key: value for key, value in supplied.items()
                           if key not in ("installed_checks", "rehearsal_tamper", "migration")}:
            raise ValueError("publication differs from the reviewed case receipt")
        directory = self.deployment_directory(publication_id, migration_link)
        if target == "disposable":
            origin = self.occurrence(publication_record)
            migration_required = self.approved_checks(work, host, origin, publication, checks)
            if tamper is not False:
                if tamper is not True or not checks or checks.get("batch_acceptance") or self.rehearsal is None:
                    raise installed.HandoffError("Deployer", "Tamper challenge requires the enrolled disposable rehearsal.")
                raw = self.read_probe_artifact(self.probe_job(work), checks["recipe"], "recipe", "Reviewer")
                installed.decode_recipe(raw, checks["recipe"], self.disposable.installed_reads)
                self.rehearsal.tamper(work, checks, raw, self.disposable.installed_reads)
            if self.disposable and not directory.exists():
                raw = None
                if checks and not checks.get("batch_acceptance"):
                    read_job = self.probe_job(work)
                    raw = self.read_probe_artifact(read_job, checks["recipe"], "recipe", "Reviewer")
                    installed.decode_recipe(raw, checks["recipe"], self.disposable.installed_reads)
                migration = self.deployment_migration(migration_link, migration_required,
                                                      origin, publication, publication_id)
                if checks and self.disposable.pool:
                    reserved = self.disposable.fresh_host(origin["issue"], publication_id)
                    self.track_reservation(recovery, reserved, origin, publication_id, publication["artifact_sha256"])
                self.disposable.package(directory, publication_id, publication, origin["issue"], attempt=work["id"],
                                        checks=checks, raw_recipe=raw, migration=migration,
                                        migration_link=migration_link)
            if checks:
                recipe = self.packaged_checks(directory, checks)
        elif checks is not None or tamper is not False or migration_link is not None:
            raise ValueError("case recipes are limited to disposable delivery")
        stage=read(directory/"stage.json")
        flow_component = None
        if stage.get("fresh_target"):
            if target != "disposable" or not checks or not self.disposable.pool:
                raise ValueError("fresh targets are restricted to reviewed disposable checks")
            host = self.disposable.fresh_host(origin["issue"],publication_id,stage["fresh_target"])
            self.track_reservation(recovery, host, origin, publication_id, publication["artifact_sha256"])
        elif checks and recipe.get("disposable_registry"):
            raise installed.HandoffError("Deployer", "The reviewed registry checks require a fresh disposable reservation.")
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
        if stage.get("fresh_target"):
            repository = self.disposable.pool.repository
            if runtime.changed(repository, publication["base"], publication["commit"]):
                flow_component = self.runtime(host, host.name).stage(repository, publication["commit"])
                if recovery is not None:
                    recovery["reservation"]["flow_component"] = flow_component
        if target == "disposable" and self.disposable:
            self.disposable.transfer_staged(stage,host)
        request=directory/(target+".json")
        signature=directory/(target+".sig")
        signed=read(request)
        if recovery is not None:
            recovery["transaction"] = identifier(signed["transaction_id"])
        if signed["release_id"]!=stage["publication"] or signed["manifest_sha256"]!=stage["manifest_sha256"] or signed["release_evidence_sha256"]!=stage["release_evidence_sha256"]:
            raise ValueError("signed activation differs from the prepared release")
        if checks:
            if signed.get("hub_id") != stage.get("fresh_target",self.disposable.policy["hub_id"]):
                raise installed.HandoffError("Deployer", "Signed activation names a different disposable launcher hub.")
            if not stage.get("schema_observation") and ("drain_seconds" in signed
                    or stage["schema_version"] != read(host/"journal.json")["selected"]["schema_version"]):
                raise installed.HandoffError("Deployer", "Schema-changing recipe delivery requires a reviewed schema observation.")
        if recovery is not None:
            recovery["phase"] = "activation"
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
        elif guest := self.vm(host):
            guest.activate(request, signature)
        elif not checks or not self.confirmed_activation(host, request, signed):
            if checks and self.rehearsal:
                self.rehearsal.submitting(checks, "install")
            # The launcher verifies the signature, host, expected generation and staged evidence.
            subprocess.run(["/usr/bin/python3","-B",host/"bootstrap/launcher_bootstrap.py",host,"exec","submit",request,signature],
                           check=True,capture_output=True,timeout=90)
            if checks and self.rehearsal:
                self.rehearsal.lose_reply(checks, "install", work["attempt"], signed["transaction_id"])
        result={"release":stage["publication"],"commit":publication["commit"],"artifact_sha256":stage["artifact_sha256"],
                "publication_receipt":publication_id}
        if recovery is not None:
            recovery["phase"] = "observation"
        if guest := self.vm(host):
            result["disposable_vm"] = guest.verify_instance()
        control, state=self.inspect(host,result)
        if "drain_seconds" in signed:
            transaction=read(host/"journal.json")["transactions"][signed["transaction_id"]]
            if transaction["phase"]!="confirmed" or transaction["target"]["generation"]!=state["generation"]:
                raise ValueError("signed migration transaction is not the serving selection")
            if transaction.get("migration"):
                result["migration"]={"previous_release":transaction["previous"]["release_id"],
                                     "dataset_id":transaction["target"]["dataset_id"],
                                     **transaction["migration"]}
        if checks:
            if "suite" in stage:
                result["suite"] = stage["suite"]
            if stage.get("schema_observation"):
                if state["schema_version"] != stage["schema_observation"]["schema_version"]:
                    raise installed.HandoffError("Deployer", "Serving schema differs from the reviewed executable.")
                result["schema_observation"] = stage["schema_observation"]
                if stage.get("launcher"):
                    result["launcher"] = stage["launcher"]
                result["schema_version"] = state["schema_version"]
            if migration_link:
                result["migration_binding"] = migration_link
            if stage.get("migration_package"):
                result["migration_package"] = stage["migration_package"]
            if stage.get("fresh_target"):
                result["fresh_target"] = stage["fresh_target"]
                if flow_component is not None:
                    if recovery is not None:
                        recovery["phase"] = "flow-activation"
                    result["flow_runtime"] = self.runtime(host, state["hub"]).install(
                        signed["transaction_id"], flow_component, state["generation"], work["id"])
                if registry := recipe.get("disposable_registry"):
                    result["utility_enrollment"] = self.registry(host, control, state, registry)
                enrollment = self.disposable.installed_reads.get(installed.MANAGED_HINTS)
                if enrollment and (guest := self.vm(host)):
                    guest.rpc("enroll_managed_fixture")
                elif enrollment:
                    key = Path(enrollment["credential_file"]).read_text().strip()
                    control.call("PUT","/participants/managed-hints-fixture",{"role":"managed-hints-fixture.v1",
                        "receiver":"ascin.coordination","token_sha256":hashlib.sha256(key.encode()).hexdigest()})
            # The signed launcher hub name and the serving database identity are separate.
            # Verify uses the Core identity observed on this confirmed service.
            if not state.get("hub") or state["generation"] != signed["expected_generation"] + 1:
                raise installed.HandoffError("Deployer", "Serving Core identity is missing or its generation differs from activation.")
            result.update(installed_checks=checks, target_hub=state["hub"])
            if self.rehearsal and self.rehearsal.active(checks):
                result.update(installation=signed["transaction_id"], schema_version=stage["schema_version"])
        return {**result,"generation":state["generation"]}

    @staticmethod
    def confirmed_activation(host, request, signed):
        if not (host/"journal.json").exists():
            return False
        journal = read(host/"journal.json")
        tx = journal["transactions"].get(signed["transaction_id"])
        if not tx or tx["phase"] != "confirmed":
            return False
        if (tx["approval_sha256"] != hashlib.sha256(request.read_bytes()).hexdigest()
                or tx["target"] != journal["selected"] or journal["pending"]):
            raise installed.HandoffError("Deployer", "The original activation no longer matches the serving selection.")
        return True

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

    def approved_checks(self, work, host, origin, publication, binding):
        role = origin.get("role")
        if role not in ("reviewer.flow.v1", "implementer.flow.v1") or origin.get("state") != "succeeded" or (
                origin.get("report") or {}).get("outcome") != "passed":
            raise installed.HandoffError("Reviewer", "Missing the settled review or publication occurrence.")
        approval = None
        if role == "reviewer.flow.v1":
            assignment = self.core.call("GET", "/assignments/" + identifier(origin["id"]))
            try:
                instructions = assignment_control(assignment)
            except (TypeError, ValueError, RecursionError) as error:
                raise installed.HandoffError("Reviewer", "Review assignment has malformed installed-check instructions.") from error
            if not isinstance(instructions, dict):
                raise installed.HandoffError("Reviewer", "Review assignment is missing a pinned case context.")
            if "managed_migration_contract" in instructions and instructions["managed_migration_contract"] != migrations.VERSION:
                raise installed.HandoffError("Reviewer", "Review names an unsupported migration contract.")
            requires_recipe = "installed_check_contract" in instructions
            if requires_recipe and instructions["installed_check_contract"] != installed.SCHEMA:
                raise installed.HandoffError("Reviewer", "Review assignment names an unsupported installed-check contract.")
            if "review_approval_ref" in instructions or assignment.get("review_approval") is not None:
                approval = assignment.get("review_approval")
                if (not requires_recipe or instructions.get("review_approval_ref") != origin["id"]
                        or not isinstance(approval, dict) or approval.get("schema") != installed.REVIEW_APPROVAL
                        or not isinstance(approval.get("fields"), dict)):
                    raise installed.HandoffError("Reviewer", "Missing the pinned assignment approval contract.")
        else:
            requires_recipe = False
        if not requires_recipe:
            if binding is not None:
                raise installed.HandoffError("Reviewer", "The recipe is outside the pinned case definition.")
            return
        if not isinstance(binding, dict):
            raise installed.HandoffError("Reviewer", "Missing the approved installed recipe and passing check.")
        if (self.disposable is None or host != self.disposable.host
                or host != self.hosts["disposable"] or host == self.hosts["production"]
                or not self.receiver or work.get("job") != "flow-deployment"):
            raise installed.HandoffError("Deployer", "Recipe delivery needs the enrolled disposable host and receiver.")
        recipe = binding.get("recipe")
        batch = binding.get("batch_acceptance")
        if not batch and not installed.reference(recipe, installed.MAX_BYTES):
            raise installed.HandoffError("Reviewer", "Missing or malformed approved recipe reference.")
        try:
            if approval is not None:
                if approval["recipe"] != recipe or approval["batch_acceptance"] != batch:
                    raise ValueError("delivery differs from the pinned acceptance plan")
            elif batch and instructions["installed_tester"]["batch_acceptance"] != batch:
                raise ValueError("review context differs from the requested batch acceptance plan")
            if batch:
                if recipe is not None:
                    raise ValueError("a batch-only plan requires a null individual recipe")
                author_ref = installed.batch_plan_author(batch)
                author_role = "tester.flow.v1" if "tester" in batch else "mediator.flow.v1"
                author = self.occurrence(self.record(author_ref["report"], "case.report.v1"))
                if (author.get("role") != author_role or author["issue"] != origin["issue"]
                        or author["definition"] != origin["definition"]
                        or author["state"] != "succeeded" or author["report"]["outcome"] != "passed"
                        or installed.receipt(author) != author_ref
                        or installed.batch_plan(author["report"]["detail"]) != batch["plan"]):
                    raise ValueError("the batch acceptance plan must come from this case's settled plan author")
                recipe_tester = self.occurrence(self.record(binding["tester"]["report"], "case.report.v1"))
            else:
                recipe_tester = self.occurrence(self.record(recipe["invocation"], "artifact.put.v1"))
            original_tester = self.occurrence(self.record(publication["regression"]["invocation"], "artifact.put.v1"))
        except (ValueError, KeyError, TypeError) as error:
            raise installed.HandoffError("Reviewer", "The test references need settled same-case evidence.") from error
        for tester, outcomes in ((recipe_tester, ("passed",)),
                                 (original_tester, ("passed", "mediate", "blocked") if batch or binding.get("original", {}).get("approval_chain") else ("passed",))):
            if (tester.get("role") != "tester.flow.v1" or tester["issue"] != origin["issue"]
                    or tester["definition"] != origin["definition"]
                    or tester["state"] != "succeeded" or (tester.get("report") or {}).get("outcome") not in outcomes):
                raise installed.HandoffError("Tester", "Recipe and baseline must come from this case's settled Tester reports.")
        original = installed.baseline(original_tester)
        saved_original = binding.get("original", original)
        if saved_original.get("approval_chain"):
            try:
                original = regression.verify_selection(saved_original,
                    lambda ident: self.core.call("GET", "/occurrences/" + identifier(ident)),
                    lambda ident: self.occurrence(self.record(ident, "artifact.put.v1")),
                    origin["issue"], origin["definition"])
            except (ValueError, KeyError, TypeError) as error:
                raise installed.HandoffError("Reviewer", "Regression replacement lacks its exact authenticated owner approval chain.") from error
        if not batch and installed.recipe_reference(recipe_tester, original) != recipe:
            raise installed.HandoffError("Reviewer", "The supplied recipe differs from this Tester's exported artifact.")
        reviewed, candidate = installed.reviewed(
            origin, original, recipe_tester, recipe, publication["patch"], batch,
            assigned_fields=approval["fields"] if approval is not None else None)
        if "source_regressions" not in binding:
            reviewed.pop("source_regressions", None)
        expected = {**reviewed, "issue": origin["issue"], "definition": origin["definition"],
                    "target": {"kind": "disposable", "job": work["job"], "receiver": self.receiver},
                    "build": publication["build"], "artifact_sha256": publication["artifact_sha256"]}
        if (binding != expected or reviewed["check"] != publication["check"]
                or any(publication[key] != value for key, value in candidate.items())):
            raise installed.HandoffError("Reviewer", "Binding differs from the approved recipe, exact check, build or disposable target.")
        return instructions.get("managed_migration_contract") == migrations.VERSION

    def packaged_checks(self, directory, checks):
        try:
            if read(directory/"installed-checks.json") != checks:
                raise installed.HandoffError("Reviewer", "The preparation differs from the reviewed check binding.")
            payload = None
            if not checks.get("batch_acceptance"):
                with (directory/"recipe.json").open("rb") as recipe:
                    payload = recipe.read(installed.MAX_BYTES + 1)
        except (FileNotFoundError, json.JSONDecodeError) as error:
            raise installed.HandoffError("Reviewer", "The prepared recipe or approval binding is missing or malformed.") from error
        return installed.individual_recipe(checks, payload, self.disposable.installed_reads)

    def probe_job(self, work):
        job = "installed-check-" + digest(identifier(work["id"]))[:32]
        self.core.call("PUT", "/jobs/" + job, {"receiver": "ascin.coordination", "job_type": "ascin.case.v1"})
        return job

    def read_probe_artifact(self, job, ref, label, role):
        try:
            receipt = invoke(self.core, job + "-" + label, job, "artifact.read.v1", ref)
        except RuntimeError as error:
            raise installed.HandoffError(role, f"The retained {label} artifact could not be read.") from error
        result = receipt["result"]
        if result["reference"] != ref:
            raise installed.HandoffError(role, f"The retained {label} reference differs from its receipt.")
        return installed.artifact_bytes(ref, result["content"], role)

    def manifest_history(self, api, state, deployed, field):
        """Prepare real release receipts only for a receiver-owned disposable fixture."""
        commit = deployed["commit"]
        schema = state["schema_version"]
        prefix = "installed-manifests-" + digest([state["hub"], commit, schema])[:24]
        empty = field == "empty_history"
        job_id = prefix + ("-empty" if empty else "-history")
        binding = {"receiver": "ascin.coordination", "job_type": "ascin.build-release.v1"}
        try:
            job = api.call("PUT", f"/jobs/{job_id}", binding)
            if (job["id"] != job_id or any(job.get(k) != value for k, value in binding.items())
                    or job["source_commits"]["coordination-source"] != commit):
                raise ValueError("fixture job selected an unexpected source or binding")
            if empty:
                readback = api.call("GET", f"/jobs/{job_id}")
                return readback.get("id") == job_id and readback.get("release_publications", []) == [], job_id, []

            check = invoke(api, prefix + "-check", job_id, "coordination.check.v1")
            build = invoke(api, prefix + "-build", job_id, "coordination.build.v1")
            inputs = {"check": check["id"], "build": build["id"],
                      "target": "linux-x86_64", "schema_version": schema}
            expected = []
            for release_id in (prefix + "-first", prefix + "-second"):
                receipt = invoke(api, release_id, job_id, "release.publish.v1", inputs)
                result = receipt["result"]
                manifest = result["manifest"]
                sha = result["manifest_sha256"]
                artifact = manifest["artifact_sha256"]
                previous = inputs.get("previous_release")
                if (receipt["id"] != release_id or receipt["job"]["id"] != job_id
                        or result["release_id"] != release_id or manifest["source"]["commit"] != commit
                        or manifest.get("previous_release") != previous
                        or any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value)
                               for value in (sha, artifact))):
                    raise ValueError("publication differs from the fixture job or source")
                expected.append({"release_id": release_id, "source_commit": commit, "manifest_sha256": sha,
                                 "artifact_sha256": artifact, "previous_release": previous})
                inputs = {**inputs, "previous_release": release_id}
            readback = api.call("GET", f"/jobs/{job_id}")
        except HTTPError as error:
            if error.code not in (403, 404, 409):
                raise
            raise installed.HandoffError("Deployer", "The disposable manifest fixture could not be prepared.") from error
        except (KeyError, TypeError, ValueError, RuntimeError) as error:
            raise installed.HandoffError("Deployer", f"Manifest history fixture preparation failed. {error}") from error
        matches = readback.get("id") == job_id and readback.get("release_publications") == expected
        return matches, job_id, expected

    def run_check(self, api, state, deployed, checks, step, attempt):
        operation, field = step["operation"], step["field"]
        fixture = None
        publications = None
        managed_evidence = None
        if operation in ("hub.field.v1", "fixture.handoff-marker.v1"):
            observed = state.get(field)
        elif operation == "fixture.job-open.v1":
            # Stable across receiver crashes and Verify retries for the same installation.
            key = [checks["issue"], deployed["publication_receipt"], deployed["release"],
                   deployed["generation"], checks["recipe"]["sha256"], step["id"]]
            fixture = "installed-fixture-" + digest(key)[:32]
            path = "/jobs/" + fixture
            binding = {"receiver": "ascin.coordination", "job_type": "ascin.case.v1"}
            try:
                job = api.call("GET", path)
            except HTTPError as error:
                if error.code != 404:
                    raise
                if self.rehearsal:
                    self.rehearsal.submitting(checks, "fixture")
                job = api.call("PUT", path, binding)
                if self.rehearsal:
                    self.rehearsal.lose_reply(checks, "fixture", attempt, job["id"])
            if job.get("id") != fixture or any(job.get(k) != v for k, v in binding.items()):
                raise installed.HandoffError("Deployer", "The installed fixture job differs from its enrolled scope.")
            observed = (job.get("source_commits", {}).get("coordination-source", []) if field == "commit" else job[field])
        elif operation == installed.MANAGED_HINTS:
            try:
                fields, managed_evidence = managed_hints(
                    api, self.disposable.installed_reads[operation], deployed, checks["issue"])
            except RuntimeError as error:
                raise installed.HandoffError("Deployer", f"Managed fixture could not open its case. {error}") from error
            observed, fixture = fields[field], managed_evidence["job"]
        elif operation == installed.MANIFEST_HISTORY:
            observed, fixture, publications = self.manifest_history(api, state, deployed, field)
        else:
            path = self.disposable.installed_reads[operation]["path"]
            reply = api.call("GET", path)
            observed = reply.get(field) if isinstance(reply, dict) and field in reply else []
        expected = deployed[step["equals"]["bound"]] if isinstance(step["equals"], dict) else step["equals"]
        state_field = operation in ("hub.field.v1", "fixture.handoff-marker.v1")
        bounded = installed.scalar(observed) and (not state_field or field in state)
        result = {"id": step["id"], "operation": operation, "field": field, "expected": expected,
                  "passed": bounded and type(observed) is type(expected) and observed == expected}
        if bounded:
            result["observed"] = observed
        if fixture:
            result["fixture_job"] = fixture
        if publications is not None:
            result["fixture_publications"] = publications
        if managed_evidence is not None:
            result["fixture_receipts"] = managed_evidence["receipts"]
        return result

    def verify_flow_runtime(self, host, deployed):
        if (evidence := deployed.get("flow_runtime")) is not None:
            runtime = self.runtime(host, deployed["target_hub"])
            if runtime.observe(evidence["reviewed"], deployed["generation"]) != evidence:
                raise installed.HandoffError("Deployer", "Serving Flow identity differs from the deployment receipt.")

    def observe_checks(self, work, host, deployed, checks, steps):
        self.verify_flow_runtime(host, deployed)
        job = self.probe_job(work)
        proof_id = job + "-proof"
        link = {"verification": work["id"], "deployment": work["input"]["deployment_receipt"],
                "attempt": work["attempt"]}
        try:
            saved = self.core.call("GET", "/invocations/" + proof_id)
        except HTTPError as error:
            if error.code != 404:
                raise
            saved = None
        if saved and saved["state"] == "succeeded":
            ref = saved["result"]
            proof = json.loads(self.read_probe_artifact(job, ref, "proof-read", "Deployer"))
            result = {key: proof[key] for key in (*deployed, "passed")}
            result.update(probe_result=ref, api_evidence=proof["observations"])
            if "rehearsal" in proof:
                result["rehearsal"] = proof["rehearsal"]
            if (any(proof[key] != value for key, value in link.items())
                    or not installed.operation_match(result, deployed, checks)):
                raise installed.HandoffError("Deployer", "Saved probe result differs from the original attempt and serving build.")
        elif saved:
            # A crash can leave the write admitted. Let Core settle that exact result.
            if saved["state"] in ("queued", "running"):
                raise TimeoutError("waiting for retained installed probe result")
            raise installed.HandoffError("Deployer", "The original probe result could not be retained.")
        else:
            api, state = self.inspect(host, deployed)
            if (state["generation"], state["release"], state["hub"]) != (
                    deployed["generation"], deployed["release"], deployed["target_hub"]):
                raise installed.HandoffError("Deployer", "Serving identity differs from the deployment receipt.")
            if "schema_version" in deployed and state.get("schema_version") != deployed["schema_version"]:
                raise installed.HandoffError("Deployer", "Rehearsal serving schema differs from the same-schema install.")
            observations = [self.run_check(api, state, deployed, checks, step, work["attempt"]) for step in steps]
            _, after = self.inspect(host, deployed)
            self.verify_flow_runtime(host, deployed)
            if (state["generation"], state["release"], state["hub"]) != (after["generation"], after["release"], after["hub"]):
                raise installed.HandoffError("Deployer", "The serving target changed while installed checks ran.")
            result = {**deployed, "passed": all(step["passed"] for step in observations), "api_evidence": observations}
            if self.rehearsal:
                witness = self.rehearsal.finish(checks, observations, work["attempt"])
                if witness:
                    result["rehearsal"] = witness
            identity = {key: value for key, value in result.items() if key != "api_evidence"}
            content = encode({**identity, **link, "observations": observations})
            checksum = hashlib.sha256(content.encode()).hexdigest()
            try:
                stored = invoke(self.core, proof_id, job, "artifact.put.v1", {"content": content, "sha256": checksum})
            except RuntimeError as error:
                raise installed.HandoffError("Deployer", "The installed observations could not be retained.") from error
            result["probe_result"] = stored["result"]
        return result

    def deployment_directory(self, publication, binding):
        publication = identifier(publication)
        return self.approvals / (publication if binding is None else "migration-" + digest([publication,binding])[:48])

    def observe(self, work, target, host, recovery=None):
        tool="maintenance.promote.v1" if target=="production" else "maintenance.deploy.v1"
        deployed=self.receipt(work["input"]["deployment_receipt"],tool)
        directory = self.deployment_directory(deployed["publication_receipt"], deployed.get("migration_binding"))
        case = candidate = None
        if target == "disposable":
            record, candidate = reviewed_candidate(self.core, deployed["publication_receipt"], allow_preflight=True)
            case = self.occurrence(record)
            checks = deployed.get("installed_checks")
            self.approved_checks(work, host, case, candidate, checks)
            if checks:
                if any(deployed.get(key) != candidate[key] for key in ("commit", "artifact_sha256")):
                    raise installed.HandoffError("Deployer", "Deployment receipt differs from the reviewed build.")
                if deployed.get("fresh_target"):
                    host = self.disposable.fresh_host(case["issue"],deployed["publication_receipt"],deployed["fresh_target"])
                    self.track_reservation(recovery, host, case, deployed["publication_receipt"], deployed["artifact_sha256"])
                    if recovery is not None and deployed.get("flow_runtime"):
                        recovery["reservation"]["flow_component"] = deployed["flow_runtime"]["reviewed"]
                recipe = self.packaged_checks(directory, checks)
                return self.observe_checks(work, host, deployed, checks, recipe["steps"])
        api, state = self.inspect(host, deployed)
        probe = read(directory/"probe.json")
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
        if case and case["issue"] == SCRATCH_CLEANUP_ISSUE:
            if state["generation"] != deployed["generation"]:
                raise ValueError("scratch acceptance requires the generation settled by Deploy")
            result["scratch_probe"] = self.scratch_cleanup_probe(api, host, work, deployed, candidate, case)
        return result

    def deployment_case(self, work):
        """Resolve case identity from retained receipts, never from caller labels."""
        if work["tool"] == "maintenance.deploy.v1":
            publication, _ = reviewed_candidate(self.core, identifier(work["input"]["publication_receipt"]),
                                                allow_preflight=True)
            return self.occurrence(publication)["issue"]
        if work["tool"] == "maintenance.observe.v1":
            deployed = self.receipt(work["input"]["deployment_receipt"], "maintenance.deploy.v1")
            return (deployed.get("installed_checks") or {}).get("issue")
        return None

    def case_cancelled(self, issue):
        origin = self.core.call("GET", "/invocations/" + identifier(issue))
        job = identifier(origin["job"]["id"])
        return self.core.call("GET", "/jobs/" + job + "/cancel")["cancelled"]

    def cancellation_requested(self, work):
        issue = self.deployment_case(work)
        if issue and self.delivery_db is not None:
            with self.delivery_db:
                self.delivery_db.execute("INSERT OR IGNORE INTO case_deliveries VALUES(?,?)", (work["id"], issue))
                prior = self.delivery_db.execute("SELECT issue FROM case_deliveries WHERE id=?", (work["id"],)).fetchone()
                if prior[0] != issue:
                    raise ValueError("native delivery changed its case identity")
        return bool(issue and self.case_cancelled(issue))

    def unsettled_case_deployments(self, issue):
        # Include attempts predating this receiver revision. A local delivery DB
        # alone cannot prove that a remote attempt is settled.
        after = 0
        while True:
            rows = self.core.call("GET", "/resolve/invocations?job=flow-deployment&after=" + str(after))
            if not rows:
                return False
            for row in rows:
                after = row["cursor"]
                if (row["tool"] in ("maintenance.deploy.v1", "maintenance.observe.v1")
                        and row["state"] in ("queued", "running", "remote-queued", "remote-running", "waiting", "handoff")):
                    known = self.delivery_db.execute("SELECT issue FROM case_deliveries WHERE id=?",
                                                     (row["id"],)).fetchone() if self.delivery_db is not None else None
                    # Public receipts intentionally omit inputs. An older attempt
                    # becomes attributable when claimed through the normal receiver.
                    if known is None or known[0] == issue:
                        return True

    def reclaim_cancelled(self):
        if self.disposable is None or self.disposable.pool is None:
            return
        pool = self.disposable.pool
        for slot in pool.reservations():
            if slot.get("purpose", "case") != "case":
                continue
            issue = identifier(slot["issue"])
            try:
                origin = self.core.call("GET","/invocations/"+issue)
                job = identifier(origin["job"]["id"])
                status = self.core.call("GET","/jobs/"+job+"/cancel")
            except HTTPError as error:
                if error.code in (403,404):
                    continue
                raise
            if status["cancelled"]:
                if self.unsettled_case_deployments(issue):
                    continue
                def reconcile(host):
                    if not self.vm(host):
                        self.confirm_failed_target_reconciled(host, {"after":self.deployment_snapshot(host)})
                try:
                    pool.release(issue, identifier(slot["publication"]), reconciled=reconcile)
                except (ResetPending, ReconciliationRequired):
                    continue  # A hold on one slot must not block the other case.

    def accepted_reservation(self, work, outcome):
        if self.disposable is None or self.disposable.pool is None or work["job"] != "flow-deployment":
            raise ValueError("this operation requires the enrolled fresh disposable receiver")
        data = work["input"]
        deployment = self.receipt(data["deployment"],"maintenance.deploy.v1")
        acceptance = self.record(data["acceptance"],"case.report.v1")
        accepted = self.occurrence(acceptance)
        checks = deployment.get("installed_checks",{})
        if (not deployment.get("fresh_target") or acceptance["result"]["outcome"] != outcome
                or accepted["state"] != "succeeded"
                or accepted["role"] != "acceptor.flow.v1" or accepted["report_id"] != acceptance["id"]
                or accepted["issue"] != checks.get("issue") or accepted["definition"] != checks.get("definition")):
            raise ValueError("fresh disposable action requires a settled Test Acceptor report for the same case")
        verified = False
        for exported in accepted["exports"]:
            if exported["tool"] != "artifact.read.v1":
                continue
            try:
                proof = json.loads(exported["result"]["content"])
            except (KeyError,TypeError,ValueError):
                continue
            if (isinstance(proof,dict) and proof.get("deployment") == data["deployment"]
                    and proof.get("installed_checks") == checks and proof.get("passed") is True
                    and all(proof.get(field) == deployment[field] for field in (
                        "fresh_target", "artifact_sha256", "publication_receipt", "commit", "generation", "target_hub"))
                    and proof.get("flow_runtime") == deployment.get("flow_runtime")
                    and proof.get("disposable_vm") == deployment.get("disposable_vm")):
                verified = True
                break
        if not verified:
            raise ValueError("acceptance did not inspect the exact disposable verification proof")
        issue, publication = checks["issue"], deployment["publication_receipt"]
        if self.disposable.pool.slot(issue, publication) != deployment["fresh_target"]:
            raise ValueError("deployment names the wrong disposable reservation")
        return deployment, acceptance, issue, publication

    def prepare_fresh_utility(self, work):
        deployment, acceptance, issue, publication = self.accepted_reservation(work, "mediate")
        registry = installed.late_registry_checks(acceptance["result"]["detail"])
        if not registry:
            raise ValueError("a late disposable registry request must declare exact utility checks")
        host = self.disposable.fresh_host(issue, publication, deployment["fresh_target"])
        admin, state = self.inspect(host, deployment)
        if (state["hub"], state["generation"]) != (deployment["target_hub"], deployment["generation"]):
            raise ValueError("late utility readiness requires the original serving selection")
        self.verify_flow_runtime(host, deployment)
        return {**self.registry(host, admin, state, registry), "issue":issue, "publication":publication,
                "slot":host.name, "artifact_sha256":deployment["artifact_sha256"],
                "deployment":work["input"]["deployment"], "acceptance":acceptance["id"]}

    def release_fresh(self, work):
        deployment, acceptance, issue, publication = self.accepted_reservation(work, "passed")
        reset = self.disposable.pool.release(issue, publication)
        return {key: reset[key] for key in ("issue", "publication", "slot", "port", "released", "baseline")} | {
            "deployment": work["input"]["deployment"], "acceptance": acceptance["id"],
            "artifact_sha256": deployment["artifact_sha256"],
            **({"flow_runtime":deployment["flow_runtime"]} if deployment.get("flow_runtime") else {}),
            **({"disposable_vm":reset["instance"]} if reset.get("instance") else {}),
        }

    @staticmethod
    def confirm_failed_target_reconciled(host, failure):
        journal = host/"journal.json"
        if journal.exists():
            if read(journal)["pending"] is not None:
                raise ReconciliationRequired("the failed Core activation still requires reconciliation")
        elif failure.get("after", {}).get("selected") is not None:
            raise ReconciliationRequired("the failed Core activation journal is unavailable")
        for path in (host/"flow/runtime").glob("activation-*.json"):
            if read(path)["phase"] not in ("confirmed", "rolled-back"):
                raise ReconciliationRequired("the failed Flow switch still requires reconciliation")

    def release_failed(self, work):
        if self.disposable is None or self.disposable.pool is None or work["job"] != "flow-deployment":
            raise ValueError("failed disposable release requires an enrolled fresh target")
        inputs = work["input"]
        failed = self.core.call("GET", "/invocations/"+identifier(inputs["failure"]))
        report = self.record(inputs["reconciliation"], "case.report.v1")
        occurrence = self.occurrence(report)
        assignment = self.core.call("GET", "/assignments/"+identifier(occurrence["id"]))
        instructions = assignment_control(assignment)
        failure = failed.get("deployment_failure") or {}
        binding = failure.get("reservation") or {}
        if (failed["id"] != inputs["failure"] or failed["state"] != "failed"
                or failed["tool"] not in ("maintenance.deploy.v1", "maintenance.observe.v1")
                or failed["job"]["id"] != work["job"] or failed["caller"] != "participant:flow-native-delivery"
                or occurrence["state"] != "succeeded" or occurrence["role"] != "deployer.flow.v1"
                or occurrence["report_id"] != report["id"] or report["result"]["outcome"] != "failed"
                or instructions.get("deployment_recovery", {}).get("receipt") != failed["id"]
                or occurrence["issue"] != binding.get("issue") or occurrence["definition"] != binding.get("definition")
                or not any(item["tool"] == "receipt.inspect.v1"
                           and (item.get("result") or {}).get("id") == failed["id"]
                           for item in occurrence["exports"])):
            raise ValueError("reset requires the same case's inspected failure and settled failed Deployer report")
        issue, publication = binding["issue"], identifier(binding["publication"])
        pool = self.disposable.pool
        if pool.slot(issue, publication) != binding["slot"]:
            raise ValueError("the failed receipt names a different disposable reservation")
        _, reviewed = reviewed_candidate(self.core, publication, allow_preflight=True)
        if reviewed["artifact_sha256"] != binding["artifact_sha256"]:
            raise ValueError("the failed reservation differs from its reviewed executable")
        def reconcile(host):
            guest = self.vm(host)
            if guest:
                if failure.get("phase") != "preparation":
                    if not guest.guest.folder.exists() or not guest.rpc("reconcile", failure):
                        raise ReconciliationRequired("guest activation is not reconciled")
            else:
                self.confirm_failed_target_reconciled(host, failure)
        reset = pool.release(issue, publication, reconciled=reconcile)
        return {**binding, "failure":failed["id"], "reconciliation":report["id"], "port":reset["port"],
                "released":reset["released"], "baseline":reset["baseline"]}

    def run(self, work, recovery=None):
        if work["tool"] in ("maintenance.inspect-migration.v1", "maintenance.rehearse-migration.v1"):
            return self.prepare_migration(work)
        if work["tool"] == "maintenance.prepare-disposable-utility.v1":
            return self.prepare_fresh_utility(work)
        if work["tool"] == "maintenance.release-disposable.v1":
            return self.release_fresh(work)
        if work["tool"] == "maintenance.release-failed-disposable.v1":
            return self.release_failed(work)
        if work["tool"].startswith("maintenance.batch-"):
            if self.batch is None:
                raise ValueError("native receiver has no enrolled batch policy")
            return self.batch.run(work)
        if self.batch and self.batch.side == "production":
            raise ValueError("production batch receiver cannot run individual deployments")
        target,mutating=OPERATIONS[work["tool"]]
        host=self.hosts[target]
        self.track_target(recovery, host)
        if mutating:
            return self.deploy(work,target,host,recovery)
        return self.observe(work,target,host,recovery)


def cycle(db, receiver, targets, after=None):
    path = "/claim?after="+identifier(after) if after else "/claim"
    work=receiver.call("POST",path)
    if not work or work["id"] == after:
        return None
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='retired_deliveries'").fetchone():
        retired = db.execute("SELECT attempt FROM retired_deliveries WHERE id=?", [work["id"]]).fetchone()
        if retired:
            if retired[0] != work["attempt"]:
                raise ValueError("retired native delivery identity cannot be reused")
            try:
                receiver.call("PUT", "/outcomes/" + work["id"], {"attempt": work["attempt"],
                    "outcome": {"retired": True, "invocation": work["id"], "error": "native delivery expired after explicit job cancellation"}})
            except HTTPError as error:
                if error.code != 410:
                    raise
            return work["id"]
    if isinstance(targets, NativeTargets):
        targets.delivery_db = db
        db.execute("CREATE TABLE IF NOT EXISTS case_deliveries(id TEXT PRIMARY KEY,issue TEXT NOT NULL)")
    saved=db.execute("SELECT attempt,outcome FROM deliveries WHERE id=?",(work["id"],)).fetchone()
    if saved:
        attempt,outcome=saved
        if attempt!=work["attempt"]:
            raise ValueError("native receiver attempt changed")
    else:
        attempt=work["attempt"]
        recovery = None
        if work["tool"] in ("maintenance.deploy.v1", "maintenance.observe.v1"):
            recovery = {"phase": "preparation" if work["tool"] == "maintenance.deploy.v1" else "observation"}
        try:
            if (work["tool"] in ("maintenance.deploy.v1", "maintenance.observe.v1")
                    and getattr(targets, "cancellation_requested", lambda _: False)(work)):
                result = {"error":"Case cancelled before native delivery resumed. Reconcile its reservation before reuse."}
            else:
                result = targets.run(work, recovery) if recovery is not None else targets.run(work)
        except PublicationPending as error:
            # Do not cache a terminal outcome or retire receipt lineage. The
            # original claim will be reconsidered after other available work.
            print(f"Git publication {work['id']} attempt {attempt}: {error}", file=sys.stderr, flush=True)
            return work["id"]
        except (CapacityUnavailable, ResetPending):
            # Keep the original attempt open and let later Verify and release calls run.
            return work["id"]
        except HTTPError as error:
            if error.code>=500:
                raise
            result = {"error": error.read(512).decode(errors="replace") or f"HTTP {error.code}"}
        except (KeyError,ValueError,ReleaseCheckFailed,subprocess.CalledProcessError) as error:
            cause = error
            while cause and not isinstance(cause, ReleaseCheckFailed):
                cause = cause.__cause__
            if cause and recovery is not None:
                recovery["release_check"] = cause.receipt
            result = {"error": str(error).encode()[:512].decode(errors="ignore") or type(error).__name__}
        if recovery and "host" in recovery and "error" in result:
            observed = targets.deployment_snapshot(recovery["host"], recovery.get("transaction"))
            result["target_evidence"] = {"before":recovery["before"], "after":observed, "phase":recovery["phase"]}
            if "release_check" in recovery:
                result["target_evidence"]["release_check"] = recovery["release_check"]
            if "reservation" in recovery:
                result["target_evidence"]["reservation"] = recovery["reservation"]
        outcome = encode(result)
        # Missing staging files and service interruptions leave the attempt open.
        with db:
            db.execute("INSERT INTO deliveries VALUES(?,?,?)",(work["id"],attempt,outcome))
            if targets.batch and targets.batch.side == "production":
                targets.batch.observations.retire(work["id"])
    receiver.call("PUT","/outcomes/"+work["id"],{"attempt":attempt,"outcome":json.loads(outcome)})
    return after


def job_data_operation(operation, dataset, core, jobs, **options):
    """Flow calls this owner-local backup/removal provider with fenced writers."""
    from job_data_adapters import operate
    return operate("native-receiver", operation, dataset, core, jobs, **options)


@contextmanager
def receiver_heartbeat(receiver, site, interval=20):
    """Keep the connector binding healthy while a release check or install blocks."""
    ready = threading.Event()
    stop = threading.Event()

    def publish_health():
        while not stop.is_set():
            delay = interval
            try:
                for binding in receiver.call("GET", "/connectors"):
                    if not binding["revoked"] and binding["spec"]["expected_site"] == site:
                        receiver.call("PUT", f"/connectors/{binding['revision']}/health",
                                      {"connected": True, "reported_site": site})
                ready.set()
            except (URLError, ConnectionError, TimeoutError):
                delay = 1
            stop.wait(delay)

    thread = threading.Thread(target=publish_health, name="receiver-heartbeat", daemon=True)
    thread.start()
    try:
        yield ready
    finally:
        stop.set()
        thread.join(timeout=11)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core")
    parser.add_argument("receiver")
    parser.add_argument("state",type=Path)
    parser.add_argument("approvals",type=Path)
    parser.add_argument("disposable",type=Path)
    parser.add_argument("production",type=Path)
    parser.add_argument("--disposable-policy", type=Path)
    parser.add_argument("--handoff-rehearsal-owner", help="enrolled intake participant for the dedicated disposable rehearsal")
    parser.add_argument("--batch-side", choices=("disposable","production"))
    parser.add_argument("--batch-policy", type=Path)
    parser.add_argument("--batch-ledger", type=Path, help="shared protected directory for prepared batch plans")
    args=parser.parse_args()
    if bool(args.batch_side) != bool(args.batch_policy) or bool(args.batch_side) != bool(args.batch_ledger):
        parser.error("configure the batch side, policy and ledger together")
    if args.handoff_rehearsal_owner and (not args.disposable_policy or args.batch_side):
        parser.error("--handoff-rehearsal-owner requires a dedicated disposable policy")
    if args.batch_side=="production" and args.disposable_policy:
        parser.error("the production batch receiver cannot sign individual disposable releases")
    os.umask(0o077)
    import fcntl
    hosts = {"disposable": args.disposable.resolve(), "production": args.production.resolve()}
    batch_policy = read(args.batch_policy) if args.batch_policy else None
    disposable_policy = read(args.disposable_policy) if args.disposable_policy else None
    if setup := os.environ.get("ASCIN_BATCH_REHEARSAL_PROFILE"):
        from rehearsal_setup import Rehearsal
        rehearsal_setup = Rehearsal(Path(setup),args.core)
        rehearsal_setup.validate_receiver(args,hosts,batch_policy,disposable_policy)
        paths = [rehearsal_setup.keys/args.receiver]
        if disposable_policy:
            paths.extend(rehearsal_setup.keys/("flow-native-"+role) for role in ("builder","tester","deployer"))
        while not all(path.is_file() and path.stat().st_size for path in paths):
            time.sleep(1)
        receiver_token, *release_tokens = [path.read_text().strip() for path in paths]
        core = rehearsal_setup.admin
    else:
        rehearsal_setup = None
        core = Client(args.core,os.environ["ASCIN_NATIVE_CONTROL_TOKEN"])
        receiver_token = os.environ["ASCIN_RECEIVER_TOKEN"]
        release_tokens = [os.environ[name] for name in
                          ("ASCIN_NATIVE_BUILDER_TOKEN", "ASCIN_NATIVE_TESTER_TOKEN", "ASCIN_NATIVE_DEPLOYER_TOKEN")
                          ] if disposable_policy else []
    receiver = Client(args.core+"/receivers/"+args.receiver,receiver_token)
    scripted_worker = rehearsal_setup.scripted_worker if rehearsal_setup else None
    preparation = None
    if disposable_policy:
        clients = [core] + [Client(args.core, token) for token in release_tokens]
        preparation = DisposablePreparation(disposable_policy, hosts["disposable"], hosts["production"], clients,
                                           scripted_worker=scripted_worker)
    targets = NativeTargets(core, hosts, args.approvals, preparation, receiver=args.receiver)
    if args.batch_side:
        from native_batch import BatchTargets
        targets.batch = BatchTargets(targets,args.batch_side,batch_policy,args.batch_ledger.resolve(),
                                     rehearsal_status=bool(rehearsal_setup),
                                     scripted_worker=scripted_worker,
                                     sibling_rehearsal=bool(rehearsal_setup and rehearsal_setup.sibling_rehearsal))
    with open(str(args.state)+".lock","a") as lock, closing(sqlite3.connect(args.state)) as db:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        db.execute("CREATE TABLE IF NOT EXISTS deliveries(id TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome TEXT NOT NULL)")
        if targets.batch and targets.batch.side == "production":
            from native_batch import ProductionObservations
            targets.batch.observations = ProductionObservations(db)
        if args.handoff_rehearsal_owner:
            targets.rehearsal = rehearsal.ReceiverRehearsal(core, db, identifier(args.handoff_rehearsal_owner))
        # Give the heartbeat its own HTTP client. SQLite and target recovery
        # stay on the single dispatch thread so installations never overlap.
        with receiver_heartbeat(Client(receiver.url, receiver.token), args.receiver) as ready:
            ready.wait()
            after = None
            reclaim_at = 0
            while True:
                try:
                    if time.monotonic() >= reclaim_at:
                        targets.reclaim_cancelled()
                        if targets.batch and targets.batch.side == "production":
                            targets.batch.observations.reclaim(core)
                        elif targets.batch:
                            targets.batch.reclaim_guests()
                        reclaim_at = time.monotonic() + 20
                    after = cycle(db, receiver, targets, after)
                except (URLError, ConnectionError, FileNotFoundError, TimeoutError, subprocess.TimeoutExpired):
                    time.sleep(2)
                time.sleep(.25)


if __name__=="__main__":
    main()
