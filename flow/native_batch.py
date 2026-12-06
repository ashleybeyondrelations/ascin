"""Run an explicitly authorized Ascin batch with enrolled Linux targets and canonical Git."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
from urllib.error import HTTPError

import installed_checks as installed
import migration_package as migrations
import originating_thread as thread
import runtime_install as runtime
import batch_scenario
import acceptance_program
from ascin_flow import Client, digest, encode
from native_release import invoke, snapshot_input
from fresh_disposable import Pool, ResetPending
from git_publication import PublicationPending
from native_receiver import identifier, install_staged_file, managed_hints, managed_hints_policy, read, reconcile_selected_baseline


OPERATIONS = {
    "disposable": {"batch-compose", "batch-migration-source", "batch-baselines", "batch-runtime", "batch-readiness", "batch-prepare", "batch-verify", "batch-test-program"},
    "production": {"batch-generation", "batch-runtime", "batch-publish", "batch-promote", "batch-recover", "batch-clean"},
}
MAIN = "refs/heads/main"
FLOW_PATHS = runtime.COMPONENT_PATHS


class ProbeMismatch(ValueError):
    pass


class ProductionObservations:
    """Receiver-local read registrations and receipts pending delivery to Core."""

    def __init__(self, db):
        self.db = db
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS production_observations (
                id TEXT PRIMARY KEY, operation TEXT NOT NULL, batch TEXT NOT NULL,
                binding TEXT NOT NULL, expires INTEGER NOT NULL, receipt TEXT
            )""")

    def observe(self, api, operation, batch, issue, position, selected, request, expected):
        registration = digest([operation, batch, issue, position])
        binding = encode({"selected": selected, "member": issue, "request": request, "expected": expected})
        deadline = int(time.time()) + 60
        with self.db:
            row = self.db.execute("SELECT binding,receipt FROM production_observations WHERE id=?",
                                  (registration,)).fetchone()
            if row is not None and row[0] != binding:
                raise ValueError("production observation differs from its retained registration")
            if row is not None and row[1] is not None:
                return json.loads(row[1])
            self.db.execute("""INSERT INTO production_observations VALUES(?,?,?,?,?,NULL)
                ON CONFLICT(id) DO UPDATE SET expires=excluded.expires""",
                (registration, operation, batch, binding, deadline))
        try:
            value = api.call("GET", request["path"])
            for field in request["field"]:
                value = value[field]
            receipt = {"registration": registration, "path": request["path"], "field": request["field"],
                       "observed": value, "passed": encode(value) == encode(expected)}
            with self.db:
                stored = self.db.execute("""UPDATE production_observations SET receipt=?
                    WHERE id=? AND receipt IS NULL AND expires > unixepoch()""",
                    (encode(receipt), registration))
                if stored.rowcount != 1:
                    raise ValueError("production observation registration expired")
            return receipt
        finally:
            with self.db:
                self.db.execute("DELETE FROM production_observations WHERE id=? AND receipt IS NULL",
                                (registration,))

    def retire(self, operation):
        # The caller commits this with the receiver outcome. Core can replay
        # that outcome after a lost reply without reopening any reads.
        self.db.execute("DELETE FROM production_observations WHERE operation=?", (operation,))

    def reclaim(self, core):
        with self.db:
            self.db.execute("DELETE FROM production_observations WHERE receipt IS NULL AND expires<=unixepoch()")
        abandoned = self.db.execute("""SELECT DISTINCT batch FROM production_observations
            WHERE expires<=unixepoch()""").fetchall()
        for (batch,) in abandoned:
            try:
                current = core.call("GET", "/production-batches/"+identifier(batch))
            except HTTPError as error:
                if error.code != 404:
                    raise
                current = None
            if current is None or current["stage"] != "observe":
                with self.db:
                    self.db.execute("DELETE FROM production_observations WHERE batch=?", (batch,))


def oid(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", value):
        raise ValueError("expected an exact Git commit")
    return value


def write_once(path, data):
    """Keep the signed or observed input stable across process and network failures."""
    content = encode(data).encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / "record"
        with temporary.open("wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if path.read_bytes() != content:
                raise ValueError("a previous attempt recorded different inputs")
        fd = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


class CanonicalGit:
    def __init__(self, repository, remote):
        self.repository = Path(repository).resolve(strict=True)
        self.remote = remote
        self.last_request = 0
        if (not (remote.startswith(("/", "https://", "ssh://")) or re.match(r"git@[a-zA-Z0-9.-]+:", remote))
                or any(c.isspace() for c in remote)):
            raise ValueError("expected one enrolled canonical Git remote")

    def git(self, *args):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("ASCIN_", "GIT_"))}
        env.update(GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
        # A literal URL is used for both directions, so a configured pushurl
        # cannot redirect a publication away from the verified remote.
        if args[0] in ("ls-remote","fetch","push") and not self.remote.startswith("/"):
            time.sleep(max(0,1-(time.monotonic()-self.last_request)))
            self.last_request=time.monotonic()
        result = subprocess.run(["git", "-C", self.repository, "-c", "core.hooksPath=/dev/null",
                                 "-c", "protocol.ext.allow=never", *args],
                                text=True, capture_output=True, env=env, timeout=45)
        if result.returncode:
            raise ValueError("canonical Git operation failed: " + args[0])
        return result.stdout.strip()

    def head(self):
        observed, ref = self.git("ls-remote", "--exit-code", "--refs", "--", self.remote, MAIN).split("\t")
        if ref != MAIN:
            raise ValueError("canonical remote did not return main")
        return oid(observed)

    def retain(self, commit):
        pin = f"refs/ascin/pins/{oid(commit)}"
        # Fetching an exact object avoids a shared FETCH_HEAD and cannot pin a
        # newer main after the separate observation.
        self.git("fetch", "--no-tags", "--no-write-fetch-head", "--", self.remote, f"{commit}:{pin}")
        if self.git("rev-parse", "--verify", f"{pin}^{{commit}}") != commit:
            raise ValueError("canonical source pin differs")

    def publication_head(self):
        try:
            return self.head()
        except (ValueError, subprocess.TimeoutExpired, OSError) as error:
            diagnostic = str(error) if isinstance(error, ValueError) else type(error).__name__
            raise PublicationPending("canonical main observation unavailable: " + diagnostic) from error

    def reconcile_publication(self, new):
        observed = self.publication_head()
        if observed != new:
            raise ValueError(f"canonical main changed or did not reach the tested commit {new}: observed {observed}")

    def publish(self, old, new, *, before_push=None, reconcile=False):
        old, new = oid(old), oid(new)
        if reconcile:
            self.reconcile_publication(new)
            return
        self.git("merge-base", "--is-ancestor", old, new)
        observed = self.publication_head()
        if observed == new:
            if before_push is not None:
                before_push()
            return
        if observed != old:
            raise ValueError(f"canonical main changed from {old} to {observed}")
        # Persist the exact attempt before crossing the network write boundary.
        # A crash even before acknowledgement then permits observation only.
        if before_push is not None:
            before_push()
        try:
            self.git("push", f"--force-with-lease={MAIN}:{old}", "--", self.remote, f"{new}:{MAIN}")
        except (ValueError, subprocess.TimeoutExpired, OSError) as error:
            # The push may have applied. Only the observed ref can settle it.
            try:
                self.reconcile_publication(new)
            except PublicationPending as pending:
                diagnostic = str(error) if isinstance(error, ValueError) else type(error).__name__
                raise PublicationPending(f"canonical push acknowledgement failed: {diagnostic}; {pending}") from pending
            return
        self.reconcile_publication(new)


def installed_selection(native, host, deployment):
    journal = read(host/"journal.json")
    if journal["pending"]:
        raise TimeoutError("target activation is still pending")
    selected = journal["selected"]
    record = read(host/"releases"/(selected["release_evidence_sha256"]+".json"))
    evidence = {"release":selected["release_id"],"commit":record["manifest"]["source"]["commit"],
                "artifact_sha256":selected["artifact_sha256"],"deployment":deployment,
                "schema_version":selected["schema_version"],"dataset_id":selected["dataset_id"]}
    if record["manifest_sha256"] != selected["manifest_sha256"]:
        raise ValueError("serving manifest differs from the journal")
    api, state = native.inspect(host,evidence)
    if state["draining"] or state["schema_version"] != evidence["schema_version"]:
        raise TimeoutError("target is not ready")
    return api, {**evidence,"generation":state["generation"],"manifest_sha256":selected["manifest_sha256"]}


def activate_staged_guest(pool, host, coordinator, stage, source, launcher, transaction, *, scripted_worker=None):
    guest = pool.vm(host)
    pool.stage_launcher(host,launcher)
    for folder, name, sha in (
        ("artifacts",stage["artifact_sha256"],stage["artifact_sha256"]),
        ("releases",stage["release_evidence_sha256"]+".json",stage["release_evidence_sha256"]),
    ):
        install_staged_file(coordinator/folder/name,host/folder/name,sha)
    database = guest.initialize(pool.repository,source,stage["artifact_sha256"],launcher,stage["schema_version"],
                                **({"scripted_worker":scripted_worker} if scripted_worker else {}))
    request = host/"approvals"/(transaction+".json")
    signature = request.with_suffix(".sig")
    write_once(request,{"version":1, "action":"activate", "transaction_id":transaction,
               "host_id":host.name, "hub_id":host.name, "expected_generation":0, "dataset_id":"fresh",
               "release_id":stage["publication"], "manifest_sha256":stage["manifest_sha256"],
               "release_evidence_sha256":stage["release_evidence_sha256"], "dataset_sha256":database,
               "required_launcher_sha256":launcher})
    if not signature.exists():
        with tempfile.TemporaryDirectory(dir=request.parent) as directory:
            temporary = Path(directory)/"approval.sig"
            subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",pool.key,
                            "-in",request,"-out",temporary],check=True,timeout=5)
            os.replace(temporary,signature)
    guest.activate(request,signature)
    return guest


class BatchTargets:
    def __init__(self, native, side, policy, directory, *, rehearsal_status=False,
                 scripted_worker=None, sibling_rehearsal=False):
        self.native = native
        self.core = native.core
        self.side = side
        self.host = native.hosts[side]
        self.coordinator = native.hosts["production"]
        self.config = read(self.host/"host.json")
        self.policy = policy
        self.rehearsal_status = rehearsal_status
        self.scripted_worker = scripted_worker if rehearsal_status and side == "disposable" else None
        self.peer_rehearsal = None
        if self.scripted_worker and sibling_rehearsal:
            from peer_rehearsal import PeerRehearsal
            pool = self.guest_pool()
            if pool is None:
                raise ValueError("scripted peer acceptance requires an enrolled private guest pool")
            self.peer_rehearsal = PeerRehearsal(pool,self.coordinator)
        self.ledger = directory
        self.git = CanonicalGit(self.config["repository"], policy["canonical_remote"])
        self.key = Path(policy["signing_key"]).resolve(strict=True)
        other = native.hosts["production" if side == "disposable" else "disposable"]
        if (self.host == other or policy["host_id"] != self.config["host_id"]
                or policy["hub_id"] != self.config["hub_id"]):
            raise ValueError("batch policy is for a different host")
        signer = subprocess.check_output(["openssl","pkey","-in",self.key,"-pubout"],timeout=5)
        if signer != (self.host/"approval.pub").read_bytes() or signer == (other/"approval.pub").read_bytes():
            raise ValueError("batch target requires its own enrolled approval key")
        installed_policy = self.host/"flow"/thread.DISPOSABLE_SETUP/"capabilities.json"
        if side == "disposable" and installed_policy.is_file():
            enrollment = read(installed_policy)
            if (enrollment["host_hub"] != self.config["hub_id"]
                    or ("flow_runtime" in policy and enrollment["hub"] != self.runtime_policy()["hub"])):
                raise ValueError("disposable callback capabilities belong to a different hub")
            actions = enrollment["batch_scenario_actions"]
            self.policy = {**policy, "batch_scenario_actions":{**actions, **policy.get("batch_scenario_actions", {})}}
            if "runtime_verifier" in enrollment and "flow_runtime" in policy:
                self.policy["flow_runtime"] = {**policy["flow_runtime"], **{
                    name:enrollment["runtime_verifier"][name] for name in ("verification_program", "verification_config")
                }}

    def run(self, work):
        operation = work["tool"].removeprefix("maintenance.").removesuffix(".v1").removesuffix(".v2")
        if operation not in OPERATIONS[self.side]:
            raise ValueError("batch operation belongs to a different receiver")
        input = work["input"]
        batch = self.core.call("GET","/production-batches/"+identifier(input["batch"]))
        if not batch["request"].get("batch_job"):
            raise ValueError("native delivery requires an explicit batch job revision")
        if operation == "batch-compose" and work["tool"].endswith(".v2") != (
                batch["request"].get("workflow_version") in (2,3,4)):
            raise ValueError("composition operation does not match the frozen workflow version")
        action = {
            "batch-generation": self.generation, "batch-compose": self.compose, "batch-migration-source":self.migration_source,
            "batch-baselines": self.baselines, "batch-runtime":self.activate_runtime,
            "batch-readiness": self.readiness,
            "batch-test-program": self.test_program,
            "batch-prepare": self.prepare,
            "batch-verify": self.verify, "batch-publish": self.publish,
            "batch-promote": self.promote, "batch-recover": self.recover, "batch-clean": self.clean,
        }[operation]
        try:
            hold = batch.get("proof", {}).get("cancelled_preparation") or {}
            if (operation == "batch-baselines" and batch["stage"] == "rejected"
                    and hold.get("held") and hold.get("operation")):
                # This is an observation of the original, terminal preparation,
                # not a second preparation or a migration-baseline request.
                try:
                    result = self.observe_cancelled_preparation(input, batch, hold)
                except (KeyError, ValueError, OSError, subprocess.SubprocessError) as error:
                    # Keep the same receiver attempt open while actual state
                    # is uncertain. Do not cache an unconfirmed reconciliation.
                    raise TimeoutError(str(error)) from error
            elif operation == "batch-publish":
                result = action(work["id"], input, batch, attempt=work["attempt"])
            else:
                result = action(work["id"], input, batch)
        except acceptance_program.RetryableRead as error:
            return {"batch":batch["id"], "error":str(error), "program_failure":"disposable-read"}
        except acceptance_program.UncertainWrite as error:
            return {"batch":batch["id"], "error":str(error), "program_failure":"uncertain-write"}
        if batch.get("proof", {}).get("owner_test_exceptions"):
            result = {**result, "owner_test_exceptions":batch["proof"]["owner_test_exceptions"],
                      "effective_scope_sha256":batch["effective_scope_sha256"]}
        return {"batch":batch["id"], **result}

    def current(self, host, deployment):
        return installed_selection(self.native,host,deployment)

    def guest_pool(self):
        native = getattr(self, "native", None)
        disposable = getattr(native, "disposable", None)
        pool = getattr(disposable, "pool", None)
        return pool if isinstance(pool,Pool) and (pool.vm_config or pool.container_config) else None

    @staticmethod
    def guest_backend(pool):
        if pool.vm_config is not None:
            return {"kind":"vm","image":pool.vm_config["image_sha256"]}
        return {"kind":"container","image":pool.container_config["podman_image"]}

    def lease_record(self, batch):
        return self.ledger/identifier(batch["id"])/"disposable-lease.json"

    def guest_callback(self, pool, component):
        policy = self.program_policy()
        fixture = (policy or {}).get("fixture")
        if not fixture:
            if component:
                raise ValueError("Program readiness: enroll a guest-local Flow behavior verifier")
            return None
        # Guest bootstrap creates its own identities and keys. The shared
        # fixture's credentials, state and nested profile never cross over.
        callback = {"answer":read(Path(fixture["configuration"]))["answer"]}
        if pool.container_config is not None:
            callback["container"] = True
        if component:
            config = self.runtime_policy()
            supported = Path(__file__).with_name("runtime_probe.py")
            program = Path(config["verification_program"])
            if program.read_bytes() != supported.read_bytes() or not config.get("verification_config"):
                raise ValueError("Program readiness: this Flow verifier is not portable to the batch guest")
            verification = read(Path(config["verification_config"]))
            callback["verification"] = {key:verification[key] for key in ("brief","expected")}
        return callback

    def rehearsal_available(self, requirements):
        if not any(item["operation"] == "rehearsal" for item in requirements or []):
            return False
        return any(tool["id"] == "case.rehearse.v1" for tool in self.core.call("GET", "/tools"))

    def require_guest_programs(self, recipes):
        pool = self.guest_pool()
        if pool is None:
            return
        from peer_rehearsal import ACTIONS
        for member in (recipes or {}).get("members", {}).values():
            if "scenario" in member:
                raise ValueError("Program readiness: use a Tester-authored program for leased batch scenarios")
            if "program" not in member:
                continue
            requirements = member.get("program_requirements")
            if requirements is None:
                raise ValueError("Program readiness: declare the guest test program operations")
            for item in requirements:
                if item["operation"] == "action":
                    raise ValueError("Program readiness: the declared host action needs a guest implementation")
                if (item["operation"] == "fixture" and item["action"] in ACTIONS
                        and not getattr(self,"peer_rehearsal",None)):
                    raise ValueError("Program readiness: scripted peers require the private rehearsal enrollment")
                if item["operation"] == "fixture" and (item["action"] == "batch-status"
                        or item.get("stage") in {"Compile","InspectMigration","RehearseMigration",
                                                "Deploy","Verify","Acceptor","Batcher"}):
                    raise ValueError("Program readiness: enroll nested case delivery inside the batch guest")

    def install_guest(self, ident, batch, plan, pool):
        target = plan["targets"]["disposable"]
        stage = target["stage"]
        composition = identifier(batch["proof"]["compose"]["id"])
        lease_path = self.lease_record(batch)
        binding = {"batch":batch["id"], "composition":composition, "source":plan["source"],
                   "membership_sha256":plan["membership_sha256"], "artifact_sha256":plan["artifact_sha256"],
                   "schema_version":stage["schema_version"], "component":plan.get("flow_runtime")}
        if lease_path.exists():
            lease = read(lease_path)
            if lease["binding"] != binding:
                raise ValueError("the batch lease already holds a different reviewed candidate")
        else:
            confirmed = read(self.host/"launcher-selection.json")
            if confirmed["pending"]:
                raise TimeoutError("waiting for confirmed disposable launcher selection")
            launcher = plan.get("launchers", {}).get("disposable") or confirmed["default"]
            package = self.host/"launchers"/launcher
            if ((package/"archive.sha256").read_text().strip() != launcher
                    or stage["schema_version"] not in read(package/"launcher.json")["coordinator_schemas"]):
                raise ValueError("the confirmed disposable launcher cannot serve the batch schema")
            lease = {"binding":binding, "stage":stage, "launcher":launcher,
                     "callback":self.guest_callback(pool,binding["component"]),
                     "activation":plan.get("activation",ident)}
            write_once(lease_path,lease)
        host = pool.reserve(batch["id"],composition,purpose="batch")
        stage, launcher = lease["stage"], lease["launcher"]
        transaction = self.transaction(lease["activation"])
        guest = activate_staged_guest(pool,host,self.coordinator,stage,plan["source"],launcher,transaction,
                                     scripted_worker=getattr(self,"scripted_worker",None))
        selected = self.guest_selection(guest,host,lease)
        component = guest.rpc("batch-stage",plan["source"],lease["callback"])
        if binding["component"] is not None and component != binding["component"]:
            raise ValueError("guest Flow package differs from the reviewed batch component")
        if binding["component"] is None:
            guest.install(transaction,component,selected["generation"])
        recipes = plan.get("recipes") or {}
        if any(step["operation"] == installed.MANAGED_HINTS
               for recipe in [recipes.get("combined", {}), *recipes.get("members", {}).values()]
               for step in recipe.get("steps", [])):
            guest.rpc("enroll_managed_fixture")
        return selected

    @staticmethod
    def guest_selection(guest, host, lease):
        selected = guest.rpc("batch-selection",lease["activation"])
        binding, stage = lease["binding"], lease["stage"]
        if any(selected.get(key) != value for key, value in {
            "release":stage["publication"], "commit":binding["source"],
            "artifact_sha256":binding["artifact_sha256"], "generation":1, "dataset_id":"fresh",
            "manifest_sha256":stage["manifest_sha256"], "schema_version":binding["schema_version"],
        }.items()):
            raise ValueError("batch guest is not serving the reviewed release")
        if not selected.get("target_hub"):
            raise ValueError("batch guest did not report a serving dataset identity")
        return {**selected, "fresh_target":host.name,
                "disposable_vm":guest.verify_instance(), "composition":binding["composition"],
                "membership_sha256":binding["membership_sha256"]}

    def installed_target(self, batch, selected, activation):
        if "fresh_target" not in selected:
            if self.lease_record(batch).exists():
                raise ValueError("the batch installed receipt lost its guest binding")
            return self.current(self.host,activation)
        pool = self.guest_pool()
        if pool is None:
            raise ValueError("the original batch disposable pool is no longer enrolled")
        lease = read(self.lease_record(batch))
        binding = lease["binding"]
        if (binding["batch"] != batch["id"] or binding["composition"] != batch["proof"]["compose"]["id"]
                or selected["deployment"] != lease["activation"]):
            raise ValueError("batch verification requires the original composition and activation")
        host = pool.reserve(batch["id"],binding["composition"],expected_slot=selected["fresh_target"],purpose="batch")
        guest = pool.vm(host)
        observed = self.guest_selection(guest,host,lease)
        if observed != selected:
            raise ValueError("batch evidence belongs to a different disposable guest")
        return guest, observed

    def reclaim_guests(self):
        pool = self.guest_pool()
        if pool is None:
            return
        for slot in pool.reservations():
            if slot.get("purpose") != "batch":
                continue
            try:
                batch = self.core.call("GET","/production-batches/"+identifier(slot["issue"]))
            except HTTPError as error:
                if error.code in (403,404):
                    continue
                raise
            proof = batch.get("proof", {})
            hold = proof.get("cancelled_preparation") or {}
            publication = proof.get("cancelled_publication") or {}
            if (batch["stage"] == "cancelled-publication" or publication.get("held")
                    or (batch["stage"] == "rejected" and not publication
                        and batch.get("detail") == "selected issue cancelled before production dispatch"
                        and batch["request"].get("expected_main")
                        and ((proof.get("publish") or {}).get("id")
                             or (proof.get("accept_combined") or {}).get("report")))):
                continue
            if hold.get("held") or (batch["stage"] == "rejected"
                    and not hold and batch.get("detail") == "selected issue cancelled before production dispatch"
                    and (proof.get("prepare") or {}).get("id")
                    and not (proof.get("prepare") or {}).get("state")):
                continue
            acceptance = proof.get("accept_combined") or {}
            combined_passed = (acceptance.get("outcome", {}).get("outcome") == "passed"
                               and batch["stage"] != "combined-accepting")
            if combined_passed or batch["stage"] in ("accepted","rejected","recovered","cancelled"):
                try:
                    if peers := getattr(self,"peer_rehearsal",None):
                        peers.reclaim(slot["slot"])
                    pool.release(slot["issue"],slot["publication"])
                except ResetPending:
                    continue

    def generation(self, ident, input, batch):
        if input["phase"] == "cancelled-publication-observation":
            return self.observe_cancelled_publication(input, batch)
        if input["phase"] == "observe":
            promoted = batch["proof"]["promote"]
            switch=self.confirmed(self.host,self.transaction(promoted["id"]),promoted["result"]["selected"]["release"])
            _, selected = self.current(self.host,promoted["id"])
            result = {"selected":selected,"migration":switch.get("migration")}
            plan = read(self.plan_path(batch))
            if plan.get("flow_runtime"):
                config = self.runtime_policy()
                installer = runtime.Installer(config["root"],config["unit"],config["hub"])
                evidence = installer.observe(plan["flow_runtime"]["sha256"],selected["generation"])
                if evidence is None:
                    raise ValueError("production Flow runtime does not match the installed release")
                result["flow_runtime"] = evidence
            if batch.get("request", {}).get("workflow_version") in (2,3,4):
                readiness = batch["proof"]["publication-readiness"]["result"]
                probes = self.production_requests(plan, batch)
                api, current = self.current(self.host,promoted["id"])
                if current != selected:
                    raise ValueError("production changed before member checks")
                registration = None
                if "production_observations" in plan:
                    if batch["stage"] != "observe" or selected != promoted["result"]["selected"]:
                        raise ValueError("production observation requires the active batch and exact promoted release")
                    registration = (ident, batch["id"])
                result["member_checks"] = self.production_checks(
                    api, batch["members"], selected, probes,
                    approved=readiness["probe_policy_sha256"] == self.production_policy_digest(),
                    registration=registration)
                if self.current(self.host,promoted["id"])[1] != selected:
                    raise ValueError("production changed during member checks")
            return result
        main = self.git.head()
        if input["phase"] == "publication-readiness":
            previous = batch["proof"]["previous"]
            _, selected = self.current(self.host, previous["deployment"])
            if selected != previous or main != input["expected_main"]:
                raise ValueError("production release or canonical main changed before publication")
            verified = batch["proof"]["verify"]
            plan = read(self.plan_path(batch))
            target = plan["targets"]["production"]["stage"]
            if (target["artifact_sha256"] != verified["result"]["artifact_sha256"]
                    or target["publication"] != verified["result"]["release"]["release_id"]):
                raise ValueError("retained production release differs from disposable verification")
            if self.launcher_for(self.host, previous["schema_version"], target["schema_version"]) != plan["launchers"]["production"]:
                raise ValueError("production launcher changed after disposable review")
            if batch["request"].get("workflow_version") == 4:
                self.require_runtime_baseline(plan, selected)
                requires_runtime = bool(plan.get("flow_runtime"))
            else:
                requires_runtime = bool(self.git.git(
                    "diff", "--name-only", input["expected_main"], plan["source"], "--", *FLOW_PATHS))
            if requires_runtime:
                proof = verified["result"].get("flow_runtime",{})
                if not plan.get("flow_runtime") or proof.get("component") != plan["flow_runtime"]["sha256"] or proof.get("passed") is not True:
                    raise ValueError("production publication requires installed disposable proof for the changed Flow runtime")
                self.runtime_policy()
            probes = self.production_requests(plan, batch)
            readiness = {}
            for member in batch["members"]:
                issue = member["issue"]
                checks = probes.get(issue)
                if not isinstance(checks,list) or not checks:
                    raise ValueError("missing production behavioral verification for " + issue)
                for check in checks:
                    if check == {"operation":installed.MANAGED_HINTS}:
                        managed_hints_policy(self.policy.get("managed_hints_fixture"))
                    else:
                        self.validate_probe(check)
                if all(check.get("path") == "/hub" for check in checks):
                    raise ValueError("a serving identity check cannot prove member behavior for " + issue)
                readiness[issue] = {"passed":True}
            return {"selected":selected,"main":main,"member_checks":readiness,
                    "probe_policy_sha256":self.production_policy_digest(), "disposable_verification":verified["id"],
                    "artifact_sha256":target["artifact_sha256"]}
        if main == input["expected_main"]:
            self.git.retain(main)
        _, selected = self.current(self.host,ident)
        result = {"selected":selected,"main":main}
        if batch["request"].get("workflow_version") == 4:
            result["runtime_baseline"] = self.runtime_baseline(selected)
        return result

    @staticmethod
    def transaction(ident):
        return "batch-switch-"+digest(ident)[:40]

    def compose(self, ident, input, batch):
        journal=read(self.coordinator/"journal.json")
        if journal["pending"]:
            raise TimeoutError("coordination is switching releases")
        binary=self.coordinator/"artifacts"/journal["selected"]["artifact_sha256"]
        if self.git.head()!=input["main"]:
            raise ValueError("canonical main moved before batch composition")
        pairs=[(m["publication"]["base"],m["publication"]["commit"]) for m in input["members"]]
        payload = {"head":input["main"], "serving":input["previous"]["commit"], "members":pairs}
        managed = batch.get("request", {}).get("workflow_version") in (2,3,4)
        if managed:
            records = batch["proof"].get("repairs") or []
            if input["repairs"] != records:
                raise ValueError("batch repair history differs from the admitted sequence")
            repairs = []
            if records:
                job = "batch-repairs-" + digest(batch["id"])[:23]
                self.open(job, "ascin.case.v1")
                for n, record in enumerate(records):
                    raw = self.native.read_probe_artifact(job, record["artifact"], f"repair-{n}", "Implementer")
                    if len(raw) > 512 * 1024:
                        raise ValueError(f"composition repair artifact observed={len(raw)} limit={512 * 1024}")
                    resolution = json.loads(raw)
                    if resolution["checkpoint"] != record["checkpoint"]:
                        raise ValueError("repair artifact differs from the retained conflict checkpoint")
                    repairs.append(resolution)
            payload["repairs"] = repairs
        self.ledger.mkdir(parents=True,exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.ledger,prefix="compose-") as directory:
            result=subprocess.run([binary,"compose-batch-source",self.git.repository,Path(directory)/"index"],
                input=encode(payload),capture_output=True,text=True,timeout=60)
        if result.returncode:
            raise ValueError(result.stderr.strip()[-512:])
        composition = json.loads(result.stdout) if managed else {"commit":result.stdout.strip()}
        complete = composition.get("commit")
        conflict = composition.get("checkpoint")
        if bool(complete) == bool(conflict):
            raise ValueError("composition result must contain exactly one candidate commit or retained checkpoint")
        kind = "complete" if complete else "conflict"
        if composition.get("kind", kind) != kind:
            raise ValueError("composition result kind differs from its candidate/checkpoint")
        composition["kind"] = kind
        oid(complete or conflict)
        if conflict:
            oid(composition.get("delta"))
            paths = composition.get("paths")
            if not isinstance(paths, list) or not paths or len(paths) > 8 or len(set(paths)) != len(paths):
                raise ValueError("composition conflict requires exact bounded affected paths")
        if managed and self.policy.get("allow_reviewed_migrations") is True:
            deltas = migrations.collision_evidence(self.git.repository, input["members"])
            if composition.get("checkpoint") and deltas["collisions"]:
                paths = {step["path"] for steps in deltas["members"].values() for step in steps}
                if set(composition["paths"]) <= paths | {migrations.CATALOG}:
                    _, disposable = self.current(self.host, ident)
                    starts = (disposable,input["previous"])
                    composition["migration_collision"] = {
                        **deltas, "starts":starts, "starting_catalogs":self.starting_migration_catalogs(starts)}
        if any(member.get("batch_acceptance") for member in input["members"]):
            actions = self.policy.get("batch_scenario_actions", {})
            catalog = {}
            for name in sorted(actions):
                action = batch_scenario.checked_action(actions, name)
                catalog[name] = {key:action[key] for key in ("inputs", "fields")}
            catalog.update(self.scenario_utilities())
            composition["scenario_actions"] = catalog
            composition["program_requirements"] = {
                member["issue"]:member["batch_acceptance"].get("program_requirements")
                for member in input["members"] if member.get("batch_acceptance")}
            if program_policy := self.program_policy():
                composition["program_capabilities"] = {
                    "identities":{name:scope["routes"] for name,scope in program_policy["identities"].items()},
                    "fixture_actions":program_policy.get("fixture", {}).get("actions", []),
                    "restart":bool(program_policy.get("restart")),
                }
                if "batch-status" in composition["program_capabilities"]["fixture_actions"]:
                    composition["program_capabilities"]["batch_status"] = {
                        "arguments":{"as":["observer","unrelated"]},
                        "result":"fields.status from the batch containing only the started fixture case"}
        composition["disposable_tools"] = {"available":self.guest_pool() is not None,
            "contract":"utilities/README.md", "scope":"assigned isolated guest", "routes":"reviewed API paths"}
        if "production_observation_reads" in self.policy:
            composition["production_observation_reads"] = self.policy["production_observation_reads"]
        return {**composition,"main":input["main"],"membership_sha256":input["membership_sha256"]}

    def scenario_utilities(self):
        try:
            catalog = self.core.call("GET", "/resolve/batch-utilities")
            import disposable_tools
            return {name:disposable_tools.load(self.git.repository, name, entry)
                    for name,entry in catalog.items()}
        except HTTPError as error:
            if error.code != 404:
                raise
            return {}

    def migration_source(self, ident, input, batch):
        if not self.policy.get("allow_authored_migration"):
            raise ValueError("the disposable receiver does not allow managed SQL authoring")
        plan = json.loads(batch["proof"]["migrator"]["outcome"]["detail"])
        package = plan["migration_package"]
        reference = batch["proof"]["migrator"]["artifact"]
        if not isinstance(package,dict) or type(package.get("from_schema")) is not int:
            raise ValueError("the authored package must name the composed starting catalog")
        job = "batch-migration-" + digest(batch["id"])[:23]
        self.open(job,"ascin.case.v1")
        content = self.native.read_probe_artifact(job,reference,"authored-sql","Migrator").decode()
        if set(package) == {"id","from_schema"}:
            scripts = [{"id":package["id"],"sql":content}]
        elif set(package) == {"ids","from_schema"} and self.policy.get("allow_reviewed_migrations") is True:
            scripts = json.loads(content)
            if (not isinstance(scripts,list) or not 1 <= len(scripts) <= 8
                    or any(not isinstance(step,dict) or set(step) != {"id","sql"} for step in scripts)
                    or [step["id"] for step in scripts] != package["ids"]):
                raise ValueError("authored migration artifact differs from the declared ordered steps")
        else:
            raise ValueError("migration package must name its bounded SQL artifact and ordered catalog steps")
        start = package["from_schema"]
        if (any(not isinstance(step["id"],str) or not isinstance(step["sql"],str) for step in scripts)
                or plan["schema_version"] != start+len(scripts)):
            raise ValueError("the authored package does not match the target schema")
        expected = [step["id"] + ".v" + str(start+i) for i,step in enumerate(scripts,1)]
        if (not isinstance(plan.get("paths"),dict) or not plan["paths"]
                or any(not isinstance(path,list) or path[-len(expected):] != expected
                       for path in plan["paths"].values())):
            raise ValueError("authored migrations must be the final ordered steps for every declared start")
        # Stage only Git objects in a private index. The SQL runs later on copies.
        journal = read(self.coordinator/"journal.json")
        binary = self.coordinator/"artifacts"/journal["selected"]["artifact_sha256"]
        self.ledger.mkdir(parents=True,exist_ok=True)
        source = input["source"]
        appended = []
        with tempfile.TemporaryDirectory(dir=self.ledger,prefix="migration-source-") as directory:
            for offset, script in enumerate(scripts):
                completed = subprocess.run([binary,"append-batch-migration",self.git.repository,Path(directory)/"index"],
                    input=encode({"base":source,"from_schema":start+offset,**script}),
                    text=True,capture_output=True,timeout=60)
                if completed.returncode:
                    raise ValueError(completed.stderr.strip()[-512:])
                result = json.loads(completed.stdout)
                if result["migration"] != expected[offset] or result["base"] != source:
                    raise ValueError("appended migration differs from the reported package")
                appended.append({"id":result["migration"],"path":result["path"],"commit":result["commit"]})
                source = result["commit"]
        return {**result,"base":input["source"],"artifact":reference,
                **({"migrations":appended} if "ids" in package else {})}

    def plan_path(self, batch):
        folder = self.ledger/identifier(batch["id"])
        if epoch := batch.get("proof", {}).get("utility_acceptance_return"):
            folder = folder/("replan-"+digest(epoch)[:26])
        return folder/"plan.json"

    def reusable(self, ident, job, tool, inputs=None):
        # Admission checks the retained input even for a succeeded invocation.
        try:
            return invoke(self.core,ident,job,tool,inputs)
        except RuntimeError as error:
            raise ValueError(str(error)) from error

    def open(self, job, kind, candidate=None):
        return self.core.call("PUT","/jobs/"+job,{"receiver":"ascin.coordination",
            "job_type":kind,**({"candidate":candidate} if candidate else {})})

    def snapshot(self, snapshot_id, host):
        return snapshot_input(self.coordinator,host,snapshot_id)

    @staticmethod
    def launcher_for(host, previous_schema, target_schema):
        if previous_schema == target_schema:
            return None
        try:
            selection = read(host/"launcher-selection.json")
            if selection.get("pending"):
                raise TimeoutError("waiting for launcher selection to finish")
            launcher = selection["default"]
            if not isinstance(launcher,str) or not re.fullmatch(r"[0-9a-f]{64}",launcher):
                raise ValueError("no confirmed launcher package")
            package = host/"launchers"/launcher
            supported = read(package/"launcher.json")["coordinator_schemas"]
            if (package/"archive.sha256").read_text().strip() != launcher or any(
                    schema not in supported for schema in (previous_schema,target_schema)):
                raise ValueError("confirmed launcher does not support the migration schemas")
            return launcher
        except (FileNotFoundError, KeyError, TypeError, ValueError) as error:
            raise ValueError(f"confirm a launcher supporting schemas {previous_schema} and {target_schema}: {error}") from error

    def starting_migration_catalogs(self, starts):
        return {baseline["release"]:migrations.catalog(self.git.repository,baseline["commit"],baseline["schema_version"])
                for baseline in starts}

    def observe_cancelled_preparation(self, input, batch, hold):
        original = identifier(hold["invocation"])
        receipt = hold["operation"]
        if (receipt["id"] != original or receipt["state"] not in
                ("succeeded", "failed", "interrupted", "cancelled", "expired")
                or input["source"] != batch["proof"]["source"]):
            raise ValueError("cancellation must reconcile the original settled preparation")
        prepared = (receipt.get("result") or {}).get("selected")
        plan_path = self.plan_path(batch)
        plan = read(plan_path) if plan_path.exists() else None
        if plan is not None and plan["source"] != input["source"]:
            raise ValueError("cancellation plan belongs to a different candidate")
        lease_path = self.lease_record(batch)
        if lease_path.exists():
            pool = self.guest_pool()
            if pool is None:
                raise ValueError("the original disposable pool is not enrolled")
            lease = read(lease_path)
            binding = lease["binding"]
            composition = binding["composition"]
            if (binding["batch"] != batch["id"] or composition != batch["proof"]["compose"]["id"]
                    or binding["source"] != input["source"]):
                raise ValueError("cancellation belongs to a different disposable lease")
            slot = pool.slot(batch["id"], composition)
            host = pool.root/slot
            observed_path = lease_path.parent/("cancelled-prepare-"+digest(original)[:26]+".json")
            if observed_path.exists():
                evidence = read(observed_path)
                if evidence["original"] != original or evidence["slot"] != slot:
                    raise ValueError("saved cancellation evidence belongs to a different preparation")
            elif host.exists():
                reservation = read(host/"reservation.json")
                pool.verify_backend(reservation)
                if ((reservation["issue"], reservation["publication"], reservation["slot"],
                     reservation.get("purpose")) != (batch["id"], composition, slot, "batch")):
                    raise ValueError("cancellation may only reconcile the original reservation")
                snapshot = self.native.deployment_snapshot(host, self.transaction(lease["activation"]))
                if receipt["state"] == "succeeded":
                    observed = self.guest_selection(pool.vm(host), host, lease)
                    if observed != prepared:
                        raise ValueError("serving guest differs from the original preparation receipt")
                    snapshot["selection"] = observed
                evidence = {"original":original, "slot":slot, "reservation":reservation,
                            "activation":lease["activation"], "observed":snapshot}
                # The reset can complete before its acknowledgement. Retain
                # the observed identity and state before destroying the guest.
                write_once(observed_path, evidence)
            elif pool.release_record(slot).exists() or receipt["state"] == "succeeded":
                raise ValueError("original disposable reservation is missing without retained observation")
            else:
                # The lease was written before reserve; no allocation was made.
                # If external state is present without its reservation, fail closed.
                storage = Path((pool.vm_config or pool.container_config)["root"])
                if (storage/slot).exists():
                    raise ValueError("disposable guest exists without its retained reservation")
                return {"original":original, "resolution":"not-allocated",
                        "target":{"slot":slot,"allocated":False,"activation":lease["activation"]}}
            reset = pool.release(batch["id"], composition)
            if not reset["released"] or reset["baseline"] != "empty":
                raise ResetPending("cancelled preparation reset is not confirmed")
            return {"original":original, "resolution":"reset", "target":{**evidence,"reset":reset}}

        # Shared disposable: observe the actual serving selection and the
        # original signed transaction only. Never submit or retry an install.
        if prepared and prepared.get("fresh_target"):
            raise ValueError("original guest lease evidence is missing")
        activation = plan.get("activation", original) if plan else original
        transaction = self.transaction(activation)
        journal = read(self.host/"journal.json")
        if journal["pending"]:
            raise TimeoutError("cancelled preparation activation is still pending")
        switch = journal["transactions"].get(transaction)
        _, observed = self.current(self.host, activation)
        if read(self.host/"journal.json") != journal:
            raise TimeoutError("disposable journal changed during cancellation observation")
        target = {"host":self.config["host_id"], "activation":activation,
                  "transaction":transaction, "switch":switch, "selected":observed}
        if switch and switch["phase"] == "confirmed":
            if (not plan or switch["target"] != journal["selected"]
                    or observed["release"] != plan["targets"]["disposable"]["stage"]["publication"]
                    or observed["artifact_sha256"] != plan["artifact_sha256"]):
                raise ValueError("original transaction differs from the serving disposable")
            if receipt["state"] == "succeeded" and observed != prepared:
                raise ValueError("serving disposable differs from the original preparation receipt")
            return {"original":original, "resolution":"installed", "target":target}
        if receipt["state"] == "succeeded":
            raise ValueError("successful preparation has no confirmed activation")
        if switch and switch["phase"] not in ("aborted", "failed", "restored", "rolled-back"):
            raise TimeoutError("original disposable transaction is not settled")
        baseline = (plan["targets"]["disposable"]["baseline"] if plan else
                    (batch["proof"].get("disposable-readiness") or {}).get("result", {}).get("disposable"))
        if baseline is not None and any(observed[key] != baseline[key] for key in
                ("release", "commit", "artifact_sha256", "dataset_id", "schema_version")):
            raise ValueError("serving disposable does not match the original baseline")
        return {"original":original, "resolution":"unchanged", "target":target}

    def baselines(self, ident, input, batch):
        _, disposable = self.current(self.host, ident)
        production = batch["proof"]["previous"]
        reconcile_selected_baseline(self.core, self.coordinator, self.host, disposable)
        reconcile_selected_baseline(self.core, self.coordinator, self.coordinator, production)
        result = {"commit":input["source"], "disposable":disposable, "production":production}
        if self.policy.get("allow_reviewed_migrations") is True:
            repository = self.git.repository
            result["migration_review"] = {
                **migrations.collision_evidence(repository,batch["members"]),
                "target_catalog":migrations.catalog(repository,input["source"]),
                "starting_catalogs":self.starting_migration_catalogs((disposable,production)),
            }
        return result

    def target_inputs(self, ident, batch):
        _, disposable = self.current(self.host,ident)
        production = batch["proof"]["previous"]
        migration = json.loads(batch["proof"]["migrator"]["outcome"]["detail"])
        if (not isinstance(migration,dict) or not {"schema_version","paths","intent"} <= set(migration) <= {"schema_version","paths","intent","migration_package","member_intents"}
                or not isinstance(migration["intent"],str) or not migration["intent"].strip()
                or type(migration["schema_version"]) is not int or not isinstance(migration["paths"],dict)):
            raise ValueError("Migrator must report the target schema, paths and data intent")
        managed = batch.get("request", {}).get("workflow_version") in (2,3,4)
        if managed:
            observed = batch["proof"]["migration-baselines"]["result"]["disposable"]
            if self.current(self.host,observed["deployment"])[1] != observed:
                raise ValueError("disposable changed after Migrator received its baseline")
        allowed = self.policy.get("allowed_migrations") if managed else None
        authored = batch["proof"].get("migration-source",{}).get("result",{}).get("migration")
        if authored:
            if not self.policy.get("allow_authored_migration"):
                raise ValueError("permission to use the authored migration changed before preparation")
            if allowed is not None and not isinstance(allowed,list):
                raise ValueError("allowed_migrations must contain exact migration IDs")
            allowed = [*(allowed or []),authored]
        if managed and self.policy.get("allow_reviewed_migrations") is True:
            review = batch["proof"]["migration-baselines"]["result"].get("migration_review")
            if review is None:
                raise ValueError("reviewed migration mode requires the exact observed catalog receipts")
            schema, paths = migration["schema_version"], migration["paths"]
        elif allowed is not None:
            if not isinstance(allowed, list) or any(not isinstance(item, str) for item in allowed):
                raise ValueError("allowed_migrations must contain exact migration IDs")
            schema, paths = migration["schema_version"], migration["paths"]
            starts = {target["release"] for target in (disposable,production) if target["schema_version"] != schema}
            if (set(paths) != starts or any(not isinstance(items,list) or not items
                    or any(not isinstance(item,str) or item not in allowed for item in items)
                    for items in paths.values())):
                raise ValueError("Migrator package is outside the enrolled migration capability or exact starts")
        else:
            schema = self.policy.get("schema_version",production["schema_version"])
            paths = self.policy.get("migration_paths",{})
            if migration["schema_version"]!=schema or migration["paths"]!=paths:
                raise ValueError("Migrator plan differs from the enrolled release migration policy")
        if type(schema) is not int or min(schema,production["schema_version"],disposable["schema_version"])<=0:
            raise ValueError("batch policy requires a valid target schema")
        for baseline in (disposable,production):
            current=baseline["schema_version"]
            if schema<current or (schema>current and not paths.get(baseline["release"])):
                raise ValueError("provide a migration path from each exact starting release")
        return disposable, schema, paths

    def legacy_probes(self, members):
        requested = self.policy.get("probes", {})
        for member in members:
            if not requested.get(member["issue"]):
                raise ValueError("every legacy batch member needs an enrolled installed acceptance probe")
        if not self.policy.get("combined_probes"):
            raise ValueError("enroll a combined installed acceptance probe")

    def runtime_policy(self):
        config = self.policy.get("flow_runtime")
        if (not isinstance(config,dict) or not Path(config["root"]).is_absolute()
                or not isinstance(config["unit"],str) or not isinstance(config["hub"],str)):
            raise ValueError("changed Flow runtime requires an enrolled component installer")
        return config

    def program_restart_unit(self, policy, requirements):
        if not policy.get("restart") or (requirements is not None and {"operation":"restart"} not in requirements):
            return None
        if requirements is None and not self.policy.get("flow_runtime"):
            # Historical programs can still use their other enrolled operations.
            return None
        try:
            config = self.runtime_policy()
            if config["hub"] == policy["hub"] and config["unit"].strip():
                return config["unit"]
        except (ValueError, KeyError, TypeError):
            pass
        raise ValueError("Program readiness: restarting Flow requires an enrolled service unit for this disposable hub")

    def runtime_baseline(self, selected):
        if "flow_runtime" not in self.policy:
            return None
        policy = self.runtime_policy()
        installer = runtime.Installer(policy["root"], policy["unit"], policy["hub"])
        sha = installer.selected()
        observed = installer.observe(sha, selected["generation"])
        if observed is None:
            raise TimeoutError("waiting for the running Flow runtime on the confirmed Core generation")
        manifest = runtime.verify(installer.versions/sha, sha)
        return {"source":observed["source"], "sha256":sha, "files_sha256":digest(manifest["files"])}

    def runtime_readiness(self, source, disposable, batch):
        generation = batch["proof"]["generation"]["result"]
        production = batch["proof"]["previous"]
        if generation["selected"] != production or "runtime_baseline" not in generation:
            raise ValueError("observe production Flow before reviewing the batch")
        baselines = {"disposable":self.runtime_baseline(disposable),
                     "production":generation["runtime_baseline"]}
        package = runtime.package(self.git.repository, source, self.ledger/"runtime")
        sha = package["sha256"]
        candidate = digest(runtime.verify(self.ledger/"runtime"/sha, sha)["files"])
        for side, core in (("disposable", disposable), ("production", production)):
            if baselines[side] is None and self.git.git(
                    "diff", "--name-only", core["commit"], source, "--", *FLOW_PATHS):
                raise ValueError(f"enroll the {side} Flow installer before changing its runtime")
        update = any(baseline is not None and baseline["files_sha256"] != candidate
                     for baseline in baselines.values())
        if update:
            if any(baseline is None for baseline in baselines.values()):
                raise ValueError("a Flow runtime update requires both target installers")
            if not self.runtime_policy().get("verification_program"):
                raise ValueError("Flow changes require an enrolled disposable behavior verifier")
        return (package if update else None), baselines

    def require_runtime_baseline(self, plan, selected):
        baselines = plan.get("runtime_baselines", {})
        if self.side not in baselines or self.runtime_baseline(selected) != baselines[self.side]:
            raise ValueError(f"{self.side} Flow runtime changed or was not observed before review")

    def activate_runtime(self, request, input, batch):
        if input["side"] != self.side:
            raise ValueError("Flow installer operation was assigned to a different target")
        plan = read(self.plan_path(batch))
        selection = input["selection"]
        component = input["component"]
        if (component != plan.get("flow_runtime") or selection != batch["proof"][
                "prepare" if self.side=="disposable" else "promote"]["result"]["selected"]):
            raise ValueError("Flow installer must use the confirmed Core selection and retained component")
        release = self.core.call("GET","/releases/"+identifier(selection["release"]))
        if release["manifest"].get("components",{}).get("flow") != component:
            raise ValueError("serving release did not authorize this Flow component")
        if self.side == "disposable" and "fresh_target" in selection:
            guest, _ = self.installed_target(batch,selection,plan.get("activation",request))
            activated = guest.install(request,component,selection["generation"])
        else:
            activated = self.install_runtime(request,component,selection)
        return {"selection":selection,"component":component,"activation":activated}

    def install_runtime(self, request, component, selected):
        policy = self.runtime_policy()
        installer = runtime.Installer(policy["root"],policy["unit"],policy["hub"])
        _, state = self.native.inspect(self.host,selected)
        if state["hub"] != policy["hub"]:
            raise ValueError("Flow installer is enrolled to a different serving hub")
        built = runtime.package(self.git.repository,component["source"],installer.versions)
        if built != component:
            raise ValueError("Flow component bytes differ after review")
        return installer.activate(request,component["sha256"],selected["generation"])

    def verify_runtime(self, api, component, selected, batch):
        policy = self.runtime_policy()
        installer = runtime.Installer(policy["root"],policy["unit"],policy["hub"])
        installed = installer.observe(component["sha256"], selected["generation"])
        if installed is None:
            raise TimeoutError("waiting for the approved Flow runtime")
        probe = policy.get("verification_program")
        if not isinstance(probe,str) or not Path(probe).is_absolute():
            raise ValueError("enroll an installed Flow behavior verifier")
        inputs = {"batch":batch["id"],"component":component["sha256"],"source":component["source"],
                  "hub":policy["hub"],"generation":selected["generation"],"release":selected["release"],
                  "members":[m["issue"] for m in batch["members"]]}
        command = runtime.enrolled_command(probe)
        if config_file := policy.get("verification_config"):
            if not Path(config_file).is_absolute():
                raise ValueError("Flow verifier configuration must be an enrolled absolute path")
            command.append(config_file)
        # The enrolled verifier can recheck the installed service PID. Keep its
        # user-service socket available without handing it receiver credentials.
        env = {"PATH":"/usr/bin:/bin",
               "XDG_RUNTIME_DIR":os.environ.get("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")}
        reply = subprocess.run(command,input=encode(inputs),text=True,capture_output=True,timeout=90,env=env)
        if reply.returncode == 75:
            raise TimeoutError("waiting for installed Flow behavioral evidence")
        if reply.returncode != 0:
            raise ValueError("installed Flow behavioral verification failed")
        evidence = json.loads(reply.stdout)
        if (any(evidence.get(key) != value for key,value in inputs.items()) or evidence.get("passed") is not True
                or not isinstance(evidence.get("receipts"),list) or not evidence["receipts"]):
            raise ValueError("Flow behavior evidence must match this installed runtime and member set")
        for reference in evidence["receipts"]:
            receipt = api.call("GET","/invocations/"+identifier(reference))
            if receipt["state"] != "succeeded" or receipt["tool"] != "case.report.v1":
                raise ValueError("Flow behavior proof must reference a settled case report on the installed hub")
        return evidence

    def readiness(self, ident, input, batch):
        migration_package = None
        review = batch["proof"].get("migration-baselines", {}).get("result", {}).get("migration_review")
        try:
            disposable, schema, paths = self.target_inputs(ident, batch)
            if self.policy.get("allow_reviewed_migrations") is True and review is not None:
                package = migrations.candidate_package(self.git.repository,input["source"],schema,
                                                       [disposable,batch["proof"]["previous"]])
                plan = json.loads(batch["proof"]["migrator"]["outcome"]["detail"])
                migrations.verify_plan(package,plan)
                intents = plan.get("member_intents", {})
                if review["collisions"]:
                    migrations.verify_member_intents(package, review["members"], intents)
                migration_package = {**package,"intent":plan["intent"],"member_intents":intents}
        except ValueError as error:
            if review is not None:
                raise ValueError("Migration planning: " + str(error)) from error
            raise
        combined = batch["proof"]["plan_checks"]["recipe"]
        if self.native.disposable is None:
            raise ValueError("batch recipes require the enrolled disposable acceptance runner")
        reads = self.native.disposable.installed_reads
        job = "batch-recipes-" + digest(batch["id"])[:23]
        self.open(job, "ascin.case.v1")

        def recipe(ref, label, *, combined=False):
            raw = self.native.read_probe_artifact(job, ref, label, "Implementer")
            decoded = installed.decode_checked_recipe(raw, ref, reads, combined=combined)
            steps = decoded["steps"]
            if any(step["operation"] == "fixture.handoff-marker.v1" for step in steps):
                raise ValueError("the individual handoff rehearsal marker cannot prove batch behavior")
            return {"recipe":ref, "steps":steps}, decoded

        combined_recipe, decoded = recipe(combined, "combined", combined=True)
        scenarios, programs = decoded.get("scenarios", {}), decoded.get("programs", [])
        recipes = {"members":{}, "combined":combined_recipe}
        production_observations = self.enroll_production_observations(
            decoded.get("production_observations"), input["members"], batch["proof"]["previous"])
        obligations = {member["issue"]:member["batch_acceptance"] for member in input["members"]
                       if member.get("batch_acceptance")}
        if set(scenarios) & set(programs) or set(scenarios) | set(programs) != set(obligations):
            raise ValueError("Program readiness: the combined recipe must cover exactly the members with batch obligations")
        policy = self.program_policy() if programs else None
        if programs and not policy:
            raise ValueError("Program readiness: disposable test programs require an enrolled fixture policy")
        utilities = self.scenario_utilities() if obligations else {}
        for name, request in batch["proof"].get("utility_requests", {}).items():
            if request.get("implementation") and utilities.get(name, {}).get("implementation") != request["implementation"]:
                raise ValueError(f"Program readiness: the reviewed utility {name} is no longer selected")
        requirements_by_member = {}
        for issue in programs:
            approved = obligations[issue].get("program_requirements")
            declared = decoded.get("program_requirements", {}).get(issue)
            if approved is not None and declared is not None and approved != declared:
                raise ValueError("Program readiness: combined recipe changed Tester program requirements for " + issue)
            requirements = approved if approved is not None else declared
            if requirements is None:
                # Programs saved before declarations were introduced can declare them in combined review.
                raise ValueError("Program readiness: declare program_requirements in the combined recipe for " + issue)
            try:
                requirements_by_member[issue] = installed.program_requirements(requirements)
            except installed.HandoffError as error:
                raise ValueError(f"Program readiness: invalid operations for {issue}: {error}") from error
        names = set(decoded.get("program_actions", [])) | {
            item["action"] for items in requirements_by_member.values() for item in items if item["operation"] == "action"}
        if names:
            actions = self.policy.get("batch_scenario_actions", {})
            recipes["program_actions"] = {name:batch_scenario.checked_action(actions, name) for name in sorted(names)}
        selected_utilities = set(decoded.get("program_utilities", [])) | {
            item["tool"] for items in requirements_by_member.values() for item in items if item["operation"] == "utility"}
        if not selected_utilities <= utilities.keys():
            raise ValueError("Program readiness: register the selected Batch Test Acceptor utilities before review")
        if selected_utilities:
            recipes["program_utilities"] = {name:utilities[name] for name in sorted(selected_utilities)}
            if any("disposable" in entry for entry in recipes["program_utilities"].values()) and not self.guest_pool():
                raise ValueError("Program readiness: registered test tools require a dedicated disposable guest")
        for member in input["members"]:
            issue = member["issue"]
            verify = self.core.call("GET","/invocations/"+member["disposable_verification"])
            result = verify["result"]
            checks = result.get("installed_checks")
            obligation = obligations.get(issue)
            if checks is None:
                if obligation:
                    raise ValueError("missing individual verification for deferred member " + issue)
                probes = self.policy.get("probes", {}).get(issue)
                if not probes:
                    raise ValueError("missing legacy acceptance probe for " + issue)
                for probe in probes:
                    self.validate_probe(probe)
                recipes["members"][issue] = {"legacy_probes":probes}
                continue
            if (verify["state"] != "succeeded" or checks["issue"] != issue
                    or result.get("passed") is not True
                    or result["artifact_sha256"] != member["artifact_sha256"]
                    or result["commit"] != member["publication"]["commit"]):
                raise ValueError("accepted recipe does not match member " + issue)
            if checks.get("batch_acceptance") != obligation:
                raise ValueError("batch scenario was not carried from individual acceptance for " + issue)
            if obligation:
                binding = {"batch_acceptance":obligation}
                if issue in programs:
                    binding["program"] = obligation.get("program")
                    requirements = requirements_by_member[issue]
                    binding["program_requirements"] = acceptance_program.validate_requirements(
                        requirements, policy, recipes.get("program_actions", {}),
                        recipes.get("program_utilities", {}), rehearsal=self.rehearsal_available(requirements))
                    if not self.guest_pool():
                        acceptance_program.check_fixture_readiness(policy, requirements)
                        if unit := self.program_restart_unit(policy, requirements):
                            binding["restart_unit"] = unit
                else:
                    binding["scenario"] = batch_scenario.prepare(scenarios[issue], obligation["plan"]["assertions"],
                                                              self.policy.get("batch_scenario_actions", {}), utilities)
                recipes["members"][issue] = binding
            else:
                recipes["members"][issue] = recipe(checks["recipe"], "m-"+digest(issue)[:20])[0]
        launchers = {side:self.launcher_for(self.native.hosts[side], baseline["schema_version"], schema)
                     for side, baseline in (("disposable",disposable),("production",batch["proof"]["previous"]))}
        component, runtime_baselines = None, {}
        if batch["request"].get("workflow_version") == 4:
            component, runtime_baselines = self.runtime_readiness(input["source"], disposable, batch)
        if pool := self.guest_pool():
            self.require_guest_programs(recipes)
            self.guest_callback(pool,component)
        return {"commit":input["source"],"membership_sha256":input["membership_sha256"],"launchers":launchers,
                **({"disposable_backend":self.guest_backend(pool)} if pool else {}),
                **({"runtime_baselines":runtime_baselines} if runtime_baselines else {}),
                "flow_runtime":component,
                "combined_recipe":combined,"recipes":recipes,"disposable":disposable,
                **({"production_observations":production_observations} if production_observations else {}),
                "schema_version":schema,"migration_paths":paths,"runner_policy_sha256":digest(reads),
                **({"migration_package":migration_package} if migration_package else {}),
                **({"program_policy_sha256":digest(acceptance_program.checked_fixture_policy(policy,
                    [item for requirements in requirements_by_member.values() for item in requirements]))} if programs else {})}

    def prepare(self, ident, input, batch):
        folder = self.plan_path(batch)
        if folder.exists():
            plan = read(folder)
        else:
            proof = batch["proof"]
            if batch.get("request", {}).get("workflow_version") in (2,3,4):
                readiness = proof["disposable-readiness"]
                approved = self.readiness(readiness["id"], input, batch)
                if {**approved, "batch":batch["id"]} != readiness["result"]:
                    raise ValueError("disposable inputs changed after Reviewer approval")
                disposable = approved["disposable"]
                schema, paths = approved["schema_version"], approved["migration_paths"]
                recipes = approved["recipes"]
                component = approved["flow_runtime"]
            else:
                disposable, schema, paths = self.target_inputs(ident, batch)
                self.legacy_probes(input["members"])
                recipes = {}
                component = None
            production = proof["previous"]
            migration_retry = proof.get("migration_mediation", {}).get("report")
            preparation = [batch["id"],migration_retry] if migration_retry else batch["id"]
            if epoch := proof.get("utility_acceptance_return"):
                preparation = [preparation, epoch]
            prefix = "batch-"+digest(preparation)[:23]
            build_job, test_job, stage_job = (prefix+"-"+name for name in ("build","check","stage"))
            for job in (build_job,test_job):
                opened=self.open(job,"ascin_maintenance_batch",batch["proof"]["compose"]["id"])
                if opened["source_commits"]["coordination-source"]!=input["source"]:
                    raise ValueError("batch work opened on a different source pin")
            self.open(stage_job,"ascin.deployment.v1")
            checks={}
            source_regressions={}
            for member in input["members"]:
                issue=member["issue"]
                review=self.core.call("GET","/invocations/"+member["publication"]["check"])
                regression=review["result"]["regression"]
                check=self.reusable(prefix+"-m-"+digest(issue)[:20],test_job,"case.check.v1",
                                    {"regression":regression})
                if check["result"]["passed"] is not True or check["result"]["base"] != input["source"]:
                    raise ValueError("combined candidate failed the independent regression for "+issue)
                checks[issue]=check["id"]
                ledger = member.get("source_regressions")
                if ledger is not None:
                    if not isinstance(ledger, list) or not ledger:
                        raise ValueError("missing reviewed source regressions for " + issue)
                    reruns = []
                    current_checks = {digest(regression):check}
                    for position, entry in enumerate(ledger):
                        regression = entry["regression"]
                        key = digest(regression)
                        rerun = current_checks.get(key)
                        if rerun is None:
                            rerun = self.reusable(prefix+"-r-"+digest([issue,position,entry])[:20],
                                                  test_job,"case.check.v1",{"regression":regression})
                            current_checks[key] = rerun
                        result = rerun["result"]
                        if (result.get("passed") is not True or result.get("base") != input["source"]
                                or result.get("regression") != regression):
                            raise ValueError("combined candidate failed reviewed regression for " + issue)
                        reruns.append({**entry, "rerun":rerun["id"]})
                    source_regressions[issue] = reruns
            checked=self.reusable(prefix+"-suite",build_job,"coordination.check.v1")
            built=self.reusable(prefix+"-binary",build_job,"coordination.build.v1")
            stages={}
            for side, baseline in (("production",production),("disposable",disposable)):
                host=self.native.hosts[side]
                release=prefix+"-"+side
                current=baseline["schema_version"]
                migrations=paths.get(baseline["release"],[])
                publish = "release.publish.v2" if component else "release.publish.v1"
                self.reusable(release,build_job,publish,
                    {**({"components":{"flow":component}} if component else {}), "check":checked["id"],"build":built["id"],"target":"linux-x86_64","schema_version":schema,
                     "previous_release":baseline["release"],
                     "compatible_from_schemas":[schema] if schema==current else [],"migrations":migrations})
                self.reusable(release+"-validate",test_job,"release.validate.v1",{"release_id":release})
                inputs={"release_id":release}
                reviewed_migration = batch.get("request",{}).get("workflow_version") in (2,3,4) and approved.get("migration_package")
                try:
                    if reviewed_migration:
                        snapshot=snapshot_input(self.coordinator,host,release,expected=baseline)
                    else:
                        snapshot=self.snapshot(release,host)
                    if snapshot:
                        inputs["snapshot"]=snapshot
                    rehearsal=self.reusable(release+"-rehearse",test_job,"migration.rehearse.v1",inputs)
                except ValueError as error:
                    if reviewed_migration:
                        raise ValueError("Migration planning: " + str(error)) from error
                    raise
                stage=self.reusable(release+"-stage",stage_job,"release.stage.v1",{"publication":release})["result"]
                if not stage["artifact_sha256"]==built["artifact_sha256"]==rehearsal["result"]["artifact_sha256"]:
                    raise ValueError("staged targets did not retain the one checked executable")
                expected={"from_schema":current,"to_schema":schema,"applied_migrations":migrations}
                if rehearsal["result"]["migration"]!=expected:
                    raise ValueError("observed migration steps differ from the approved release path")
                if (batch.get("request",{}).get("workflow_version") in (2,3,4)
                        and approved.get("migration_package") and schema != current
                        and (rehearsal["result"]["previous_release"] != baseline["release"]
                             or rehearsal["result"]["recovery"]["strategy"] != approved["migration_package"]["recovery"])):
                    raise ValueError("migration rehearsal differs from the reviewed starting release or recovery")
                stages[side] = {"stage":{**stage,"schema_version":schema},
                                "baseline":baseline,"rehearsal":rehearsal["id"]}
            build_dataset=read(self.coordinator/"journal.json")["selected"]["dataset_id"]
            plan={"source":input["source"],"build":built["id"],"build_dataset":build_dataset,"membership_sha256":input["membership_sha256"],
                  "targets":stages,"artifact_sha256":built["artifact_sha256"],"regressions":checks,"source_regressions":source_regressions}
            if batch.get("request",{}).get("workflow_version") in (3,4):
                plan["activation"] = ident
            if component:
                plan["flow_runtime"] = component
            if recipes:
                if approved.get("migration_package"):
                    plan["migration_package"] = approved["migration_package"]
                plan["recipes"]=recipes
                if "production_observations" in approved:
                    plan["production_observations"] = approved["production_observations"]
                plan["launchers"]=approved["launchers"]
                plan["runner_policy_sha256"]=approved["runner_policy_sha256"]
                if "disposable_backend" in approved:
                    plan["disposable_backend"] = approved["disposable_backend"]
                if "runtime_baselines" in approved:
                    plan["runtime_baselines"] = approved["runtime_baselines"]
                if "program_policy_sha256" in approved:
                    plan["program_policy_sha256"] = approved["program_policy_sha256"]
            write_once(folder,plan)
        if any(plan[k]!=input[k] for k in ("source","membership_sha256")):
            raise ValueError("batch plan differs from the frozen request")
        target=plan["targets"]["disposable"]
        if "launchers" in plan and self.launcher_for(self.host, target["baseline"]["schema_version"],
                                                     target["stage"]["schema_version"]) != plan["launchers"]["disposable"]:
            raise ValueError("disposable launcher changed after Reviewer approval")
        pool = self.guest_pool()
        if ("disposable_backend" in plan
                and (pool is None or self.guest_backend(pool) != plan["disposable_backend"])):
            raise ValueError("the reviewed batch disposable backend is no longer enrolled")
        transaction = self.transaction(plan.get("activation", ident))
        if pool and (self.lease_record(batch).exists()
                     or transaction not in read(self.host/"journal.json")["transactions"]):
            selected = self.install_guest(ident,batch,plan,pool)
        else:
            if self.lease_record(batch).exists():
                raise ValueError("the original batch disposable pool is no longer enrolled")
            if (batch.get("request", {}).get("workflow_version") == 4
                    and transaction not in read(self.host/"journal.json")["transactions"]):
                self.require_runtime_baseline(plan, target["baseline"])
            selected=self.install(plan.get("activation",ident),target["stage"],target["baseline"])
        result = {"commit":plan["source"],"artifact_sha256":plan["artifact_sha256"],
                  "membership_sha256":plan["membership_sha256"],"selected":selected}
        if package := plan.get("migration_package"):
            result["migration"] = {"package":package, "rehearsals":{
                side:target["rehearsal"] for side,target in plan["targets"].items()}}
        if "flow_runtime" in plan:
            result["component"] = plan["flow_runtime"]
        return result

    @staticmethod
    def validate_probe(request):
        path = request["path"]
        if not path.startswith("/") or path.startswith("//") or "://" in path:
            raise ValueError("acceptance requires a path on the enrolled target")
        if request["method"] != "GET" or not isinstance(request["field"], list):
            raise ValueError("batch policy probes require GET and a JSON field path")
        return path

    @staticmethod
    def serving_values(selected):
        return {"{release}":selected["release"],"{commit}":selected["commit"],
                "{artifact}":selected["artifact_sha256"],"{generation}":selected["generation"]}

    def acceptance(self, api, requests, values):
        results = []
        for request in requests:
            path = self.validate_probe(request)
            value = api.call("GET",path)
            for field in request["field"]:
                value=value[field]
            wanted=values.get(request["equals"],request["equals"]) if isinstance(request["equals"],str) else request["equals"]
            if value!=wanted:
                raise ProbeMismatch("installed batch acceptance failed at "+path)
            results.append({"path":path,"observed":value})
        return results

    def enroll_production_observations(self, declarations, members, baseline):
        """Freeze case-authored assertions before Reviewer approval; never execute code."""
        if declarations is None:
            return None
        issues = {member["issue"] for member in members}
        if not isinstance(declarations, dict) or set(declarations) != issues:
            raise ValueError("production observations must cover exactly the frozen members")
        reads = self.policy.get("production_observation_reads", {})
        for issue, checks in declarations.items():
            if not isinstance(checks, list) or not 1 <= len(checks) <= 16:
                raise ValueError("production observation needs one to sixteen bounded reads for " + issue)
            for check in checks:
                if not isinstance(check, dict) or set(check) != {"method", "path", "field", "equals"}:
                    raise ValueError("production observations require exact GET assertions")
                path = self.validate_probe(check)
                if (path == "/hub" or len(path) > 1024 or path not in reads
                        or check["field"] not in reads[path]
                        or not 1 <= len(check["field"]) <= 16
                        or not all(isinstance(field, str) and 0 < len(field) <= 128 for field in check["field"])):
                    raise ValueError("production observation exceeds enrolled read scope for " + issue)
            if len(encode(checks)) > 16384:
                raise ValueError("production observation exceeds declaration bound")
        return {"members":declarations,"baseline":baseline,"reads_sha256":digest(reads)}

    def production_requests(self, plan, batch):
        enrollment = plan.get("production_observations")
        reviewed = batch.get("proof", {}).get("disposable-readiness", {}).get("result", {}).get("production_observations")
        if enrollment is None:
            if reviewed is not None:
                raise ValueError("the reviewed production observations are missing from the retained plan")
            return self.policy.get("production_probes", {})
        if (enrollment != reviewed or enrollment.get("baseline") != batch["proof"]["previous"]
                or enrollment != self.enroll_production_observations(
                    enrollment.get("members"), batch["members"], batch["proof"]["previous"])):
            raise ValueError("production observations differ from the reviewed baseline or permitted reads")
        return enrollment["members"]

    def production_policy_digest(self):
        probes = self.policy.get("production_probes", {})
        fixture = self.policy.get("managed_hints_fixture")
        policy = probes if fixture is None else {"probes":probes,"managed_hints_fixture":fixture}
        if "production_observation_reads" in self.policy:
            policy = {"legacy":policy,"production_observation_reads":self.policy["production_observation_reads"]}
        return digest(policy)

    def production_checks(self, api, members, selected, probes, *, approved, registration=None):
        results = {}
        values = self.serving_values(selected)
        for member in members:
            issue = member["issue"]
            requests = probes.get(issue)
            if not approved or not requests:
                results[issue] = {"passed":False,"status":"blocked","detail":"Approved production check is unavailable."}
                continue
            try:
                observations = []
                for position, request in enumerate(requests):
                    if registration is not None:
                        expected = request["equals"]
                        if isinstance(expected, str):
                            expected = values.get(expected, expected)
                        receipt = self.observations.observe(api, *registration, issue, position, selected, request, expected)
                        observations.append(receipt)
                        if not receipt["passed"]:
                            raise ProbeMismatch("installed batch acceptance failed at "+request["path"])
                    elif request == {"operation":installed.MANAGED_HINTS}:
                        flags, evidence = managed_hints(api, self.policy.get("managed_hints_fixture"), selected, issue)
                        if not all(flags.values()):
                            raise ProbeMismatch("managed job-open behavior differed from the approved check")
                        observations.append({"operation":installed.MANAGED_HINTS,"observed":flags,**evidence})
                    else:
                        observations.extend(self.acceptance(api, [request], values))
            except ProbeMismatch as error:
                results[issue] = {"passed":False,"status":"failed","detail":str(error),
                                  **({"observations":observations,"selected":selected} if registration else {})}
            except (HTTPError, ConnectionError, TimeoutError, KeyError, ValueError, TypeError, OSError, RuntimeError) as error:
                results[issue] = {"passed":False,"status":"blocked","detail":str(error)[:512]}
            else:
                results[issue] = {"passed":True,"status":"passed","observations":observations,"selected":selected}
        return results

    def verify(self, ident, input, batch):
        plan=read(self.plan_path(batch))
        prepared=batch["proof"]["prepare"]
        if (input["deployment"]!=prepared["id"] or plan["source"]!=input["source"]
                or plan["membership_sha256"]!=input["membership_sha256"]
                or plan["artifact_sha256"]!=input["artifact_sha256"]):
            raise ValueError("batch verification must reuse the prepared artifact")
        selection_id = plan.get("activation",prepared["id"])
        api, selected=self.installed_target(batch,prepared["result"]["selected"],selection_id)
        if selected!=prepared["result"]["selected"]:
            raise ValueError("disposable selected a different batch candidate")
        if "fresh_target" in selected:
            self.require_guest_programs(plan.get("recipes"))
        values = self.serving_values(selected)
        recipes = plan.get("recipes")
        if recipes and plan["runner_policy_sha256"] != digest(self.native.disposable.installed_reads):
            raise ValueError("disposable runner policy changed after Reviewer approval")
        if (component := plan.get("flow_runtime")) and "fresh_target" not in selected:
            policy = self.runtime_policy()
            installer = runtime.Installer(policy["root"],policy["unit"],policy["hub"])
            if installer.observe(component["sha256"], selected["generation"]) is None:
                raise TimeoutError("waiting for the approved Flow runtime before installed scenarios")

        def run_recipe(issue, binding):
            if "legacy_probes" in binding:
                return self.acceptance(api, binding["legacy_probes"], values)
            deployed = {**selected, "publication_receipt":selected["release"]}
            state = api.call("GET","/hub")
            checks = {"issue":issue,"recipe":binding["recipe"]}
            observations = [self.native.run_check(api, state, deployed, checks, step, 1)
                            for step in binding["steps"]]
            if not all(observation["passed"] for observation in observations):
                raise ValueError("installed checks failed for " + issue)
            return observations

        combined = (run_recipe(batch["id"], recipes["combined"]) if recipes else
                    self.acceptance(api,self.policy["combined_probes"],values))
        results={}
        deferred={}
        for member in input["members"]:
            issue=member["issue"]
            binding = recipes["members"][issue] if recipes else {}
            if binding.get("batch_acceptance"):
                if "program" in binding:
                    deferred[issue] = binding
                    results[issue] = {"passed":True,"regression":plan["regressions"][issue],"deferred":True}
                    continue
                scenario = binding["scenario"]
                reviewed = batch_scenario.prepare(scenario["steps"], binding["batch_acceptance"]["plan"]["assertions"],
                                                  self.policy.get("batch_scenario_actions", {}),
                                                  {name:action for name, action in scenario["actions"].items()
                                                   if "implementation" in action})
                if reviewed != scenario:
                    raise ValueError("disposable scenario action policy changed after Reviewer approval")
                observed = api.call("GET","/hub")
                identity = {"batch":batch["id"], "issue":issue, "target":selected, "hub":observed["hub"],
                            "combined_recipe":recipes["combined"]["recipe"], "component":plan.get("flow_runtime")}
                steps = batch_scenario.run(api, scenario, identity, self.plan_path(batch).parent/"scenarios",
                                           read=read, retain=write_once, registry=self.core)
                results[issue] = {"passed":True,"regression":plan["regressions"][issue],
                                  "batch_acceptance":{"binding":binding["batch_acceptance"], "target":selected,
                                                      "recipe":identity["combined_recipe"],"steps":steps}}
                continue
            observations = (run_recipe(issue, binding) if recipes else
                            self.acceptance(api,self.policy["probes"][issue],values))
            results[issue]={"passed":True,"regression":plan["regressions"][issue],
                            "observations":observations}
        for issue, ledger in plan.get("source_regressions", {}).items():
            results[issue]["source_regressions"] = ledger
        if self.installed_target(batch,selected,selection_id)[1]!=selected:
            raise ValueError("disposable changed during batch acceptance")
        stage=plan["targets"]["production"]["stage"]
        release={"release_id":stage["publication"],"manifest_sha256":stage["manifest_sha256"]}
        install_proof={**selected,"combined_observations":combined,
                       "rehearsal":plan["targets"]["disposable"]["rehearsal"]}
        if package := plan.get("migration_package"):
            install_proof["migration"] = {"package":package, "rehearsals":{
                side:target["rehearsal"] for side,target in plan["targets"].items()}}
        verified={"commit":input["source"],"artifact_sha256":plan["artifact_sha256"],
                  "membership_sha256":input["membership_sha256"],"verified":True,"deployment":input["deployment"],
                  "release":release,"install_proof":install_proof,"member_results":results}
        if component:
            if "fresh_target" in selected:
                api.observe(component,selected["generation"])
                binding = {"batch":batch["id"], "component":component["sha256"],"source":component["source"],
                           "hub":selected["target_hub"],"generation":selected["generation"],
                           "release":selected["release"],"members":[member["issue"] for member in batch["members"]]}
                result = api.rpc("batch-runtime-proof",binding)
                if "pending" in result:
                    raise TimeoutError(result["pending"])
                behavior = result["result"]
                if (any(behavior.get(key) != value for key,value in binding.items()) or behavior.get("passed") is not True
                        or not behavior.get("receipts")):
                    raise ValueError("Flow behavior evidence does not match the serving batch guest")
                for reference in behavior["receipts"]:
                    receipt = api.call("GET","/invocations/"+identifier(reference))
                    if receipt["state"] != "succeeded" or receipt["tool"] != "case.report.v1":
                        raise ValueError("Flow behavior evidence requires a settled guest case report")
                verified["flow_runtime"] = behavior
            else:
                verified["flow_runtime"] = self.verify_runtime(api,component,selected,batch)
        if deferred:
            verified["deferred_programs"] = deferred
            for capability in ("program_actions", "program_utilities"):
                if enrolled := recipes.get(capability):
                    verified[capability] = {name:{key:entry[key] for key in ("inputs", "fields", "disposable") if key in entry}
                                            for name,entry in enrolled.items()}
        write_once(self.plan_path(batch).with_name("verified.json"),verified)
        return verified

    def program_policy(self):
        explicit = self.policy.get("test_programs")
        path = self.host/"flow"/thread.DISPOSABLE_SETUP/"programs.json"
        policy = explicit or (read(path) if path.is_file() else None)
        if policy and getattr(self,"rehearsal_status",False) and "start-flow" in policy.get("fixture",{}).get("actions",[]):
            fixture = policy["fixture"]
            policy = {**policy,"fixture":{**fixture,"actions":[*fixture["actions"],"batch-status"]}}
        if policy and getattr(self,"peer_rehearsal",None):
            from peer_rehearsal import ACTIONS
            fixture = policy.get("fixture")
            if not fixture:
                raise ValueError("scripted peers require the private disposable fixture policy")
            policy = {**policy,"fixture":{**fixture,"actions":[*fixture["actions"],*ACTIONS]}}
        return policy

    def test_program(self, ident, input, batch):
        plan = read(self.plan_path(batch))
        verified = batch["proof"]["verify"]
        issue, ref = input["member"], input["recipe"]
        if input["verification"] != verified["id"] or issue not in verified["result"]["deferred_programs"]:
            raise ValueError("test program must belong to the verified disposable batch")
        policy = self.program_policy()
        reviewed_requirements = [item for member in plan["recipes"].get("members", {}).values()
                                 for item in (member.get("program_requirements") or [])]
        reviewed_policy = acceptance_program.checked_fixture_policy(policy, reviewed_requirements) if policy else None
        if policy and digest(reviewed_policy) != plan.get("program_policy_sha256"):
            # Preserve an earlier fully pinned policy only if its original
            # effective configuration still verifies under the old digest.
            try:
                older = acceptance_program.checked_fixture_policy(policy)
            except (OSError, ValueError):
                older = None
            if older is not None and digest(older) == plan.get("program_policy_sha256"):
                reviewed_policy = older
        if not policy or digest(reviewed_policy) != plan.get("program_policy_sha256"):
            # Older plans without fixture operations have no mutable fixture
            # dependency and remain valid under their original policy digest.
            requirements = plan["recipes"].get("members", {}).get(issue, {}).get("program_requirements")
            if (not policy or digest(policy) != plan.get("program_policy_sha256")
                    or requirements is None
                    or any(item.get("operation") == "fixture" for item in requirements)
                    or any(item.get("operation") == "fixture" for member in plan["recipes"].get("members", {}).values()
                           for item in (member.get("program_requirements") or []))):
                raise ValueError("disposable program policy differs from the reviewed policy; recheck fixture readiness")
        policy = reviewed_policy
        member_recipe = plan["recipes"].get("members", {}).get(issue, {})
        requirements = member_recipe.get("program_requirements")
        prepared = batch["proof"].get("prepare", {})
        expected = prepared.get("result", {}).get("selected", {})
        isolated = "fresh_target" in expected
        restart_unit = None
        if not isolated:
            restart_unit = self.program_restart_unit(policy, requirements)
            if "restart_unit" in member_recipe and restart_unit != member_recipe["restart_unit"]:
                raise ValueError("The disposable Flow restart unit changed after program readiness")
        selection_id = plan.get("activation",prepared["id"])
        api, selection = self.installed_target(batch,prepared["result"]["selected"],selection_id)
        observed = api.call("GET","/hub")
        if (selection != expected
                or observed["hub"] != (selection["target_hub"] if isolated else policy["hub"])):
            raise ValueError("test program requires the exact verified disposable target and hub")
        job = "batch-program-"+digest(ident)[:26]
        self.open(job,"ascin.case.v1")
        source = self.native.read_probe_artifact(job,ref,"recipe","Batch Test Acceptor").decode()
        member = next(member for member in batch["members"] if member["issue"] == issue)
        binding = {"issue":issue,"batch":batch["id"],"hub":observed["hub"],"target":selection,"recipe":ref}
        if requirements is not None:
            acceptance_program.validate_requirements(requirements, policy,
                plan["recipes"].get("program_actions", {}), plan["recipes"].get("program_utilities", {}),
                rehearsal=self.rehearsal_available(requirements))
            if not isolated:
                acceptance_program.check_fixture_readiness(policy, requirements)
        original = batch["proof"].get("program_retries", {}).get(issue)
        ledger_id = identifier(original["id"]) if original and (
            original["verification"] == verified["id"] and original["recipe"] == ref) else ident
        ledger = self.plan_path(batch).parent/"programs"/ledger_id
        if isolated:
            self.require_guest_programs(plan["recipes"])
            routes = {}
            peers = getattr(self,"peer_rehearsal",None)
            peer_actions = ()
            if peers:
                from peer_rehearsal import ACTIONS
                peer_actions = ACTIONS
            guest_requirements = [item for item in requirements
                                  if item["operation"] != "rehearsal"
                                  and (item["operation"] != "fixture" or item["action"] not in peer_actions)]
            for item in guest_requirements:
                if item["operation"] == "request":
                    routes.setdefault(item["identity"],[]).extend(acceptance_program.enrolled_routes(policy,item))
            api.rpc("batch-program-ready",binding,guest_requirements,routes)

            def execute(ident, request):
                if request.get("operation") == "fixture" and request.get("action") in peer_actions:
                    acceptance_program.require_operation(requirements,request,policy)
                    if set(request) != {"id","operation","action","arguments"}:
                        raise ValueError("invalid scripted peer request")
                    return peers.execute(binding,read(self.lease_record(batch)),request)
                try:
                    result = api.rpc("batch-program-step",binding,guest_requirements,routes,ledger_id,ident,request)
                except TimeoutError as error:
                    if request["operation"] == "request" and request["method"] == "GET":
                        raise acceptance_program.RetryableRead("The batch guest did not answer the read.") from error
                    raise
                return acceptance_program.guest_result(result)
        else:
            broker = acceptance_program.FixtureBroker(api, policy, binding, ledger, write_once,
                                          restart_unit=restart_unit,
                                          actions=plan["recipes"].get("program_actions"), requirements=requirements)
            execute = broker.execute
        guest_execute = execute
        def execute(ident, request):
            if request.get("operation") == "rehearsal":
                acceptance_program.require_operation(requirements, request)
                import utility_runtime
                utility_runtime.root()
                from ascin_rehearsal.operations import rehearse
                return rehearse(self.core, plan["build"], binding, ident, request, job=job, source=plan["source"])
            return guest_execute(ident, request)
        utilities = plan["recipes"].get("program_utilities", {})
        def utility(ident, request, completed):
            acceptance_program.require_operation(requirements, request)
            if "disposable" in utilities.get(request.get("tool"), {}):
                if not isolated:
                    raise ValueError("registered test tools require an isolated disposable")
                import disposable_tools
                entry = utilities[request["tool"]]
                tool_binding = {**binding, "tool":entry["implementation"], "call":ident,
                                "arguments":request["arguments"]}
                def tool_operation(operation_id, operation):
                    if operation.get("operation") == "rehearsal":
                        import utility_runtime
                        utility_runtime.root()
                        from ascin_rehearsal.operations import rehearse
                        if {"operation":"rehearsal"} not in entry["disposable"]["requirements"]:
                            raise ValueError("rehearsal operation was not independently reviewed")
                        return rehearse(self.core, plan["build"], tool_binding, operation_id, operation, job=job, source=plan["source"])
                    result = api.rpc("batch-tool-step", tool_binding, entry["disposable"]["requirements"],
                                     operation_id, operation)
                    return acceptance_program.guest_result(result)
                return disposable_tools.execute(self.git.repository, self.core, utilities, binding, ident, request,
                    run=acceptance_program.run, execute_operation=tool_operation, retain=write_once,
                    directory=ledger/ident)
            return acceptance_program.use_utility(self.core, utilities, binding, ident, request, completed)
        steps = acceptance_program.run(source,binding,member["batch_acceptance"]["plan"]["assertions"],
                                       execute=execute,retain=write_once,directory=ledger,
                                       **({"utility":utility} if utilities else {}))
        if self.installed_target(batch,selection,selection_id)[1] != selection:
            raise ValueError("disposable changed while the test program ran")
        inbox = "batch-test-results-" + digest([batch["id"], issue, selection, ref])[:32]
        self.core.call("PUT", "/jobs/"+inbox, {"receiver":"ascin.coordination", "job_type":"ascin.development.v1"})
        for step in steps:
            self.core.call("PUT", "/jobs/"+inbox+"/messages/"+step["id"], {
                "topic":"test.acceptance-result", "body":{"issue":issue, "batch":batch["id"],
                "verification":verified["id"], "target":selection, "recipe":ref, "criterion":step["id"], "result":step}})
        return {"member":issue,"verification":verified["id"],"passed":True,
                "batch_acceptance":{"binding":member["batch_acceptance"],"target":selection,"recipe":ref,
                                    "steps":steps, "results_inbox":inbox}}

    def observe_cancelled_publication(self, input, batch):
        hold = batch["proof"]["cancelled_publication"]
        operation = hold["operation"]
        original = identifier(hold["invocation"])
        base = oid(hold["base"])
        candidate = oid(hold["candidate"])
        if (batch["stage"] not in ("rejected", "cancelled-publication")
                or not hold["held"] or operation["id"] != original
                or operation["state"] not in ("succeeded", "failed", "interrupted", "cancelled", "expired")
                or base != input["expected_main"] or base != batch["request"]["expected_main"]
                or candidate != batch["proof"]["source"]):
            raise ValueError("cancellation observation requires the settled original publisher")
        # Observation only; the original publisher's durable write-ahead
        # record is never removed or modified. A failed operation with no
        # write boundary crossed is a positive no-effect proof at base.
        record = self.ledger/("git-publication-"+original+".json")
        observed = self.git.publication_head()
        if not self.ledger.is_dir():
            raise PublicationPending("original publication ledger is unavailable")
        try:
            record.stat()
            no_effect = False
        except FileNotFoundError:
            no_effect = operation["state"] == "failed"
        if observed != candidate and not (observed == base and no_effect):
            raise PublicationPending("cancelled publication remains unresolved at canonical main " + observed)
        return {"original":original,"base":base,"candidate":candidate,
                "main":observed,"no_effect":no_effect}


    def require_source_reconciliation(self, input, batch):
        # Core owns the historical dispositions and the independently reviewed
        # reconciliation. No local ledger mutation or operator note alone can
        # release an unresolved delta.
        history = self.core.call("GET", "/production-batches")
        if not isinstance(history, list):
            raise ValueError("published source history is unavailable")
        pending, completed = {}, set()
        for record in history:
            proof = record["proof"]
            if record["stage"] == "accepted":
                accepted = proof.get("source_reconciliation") or {}
                published = proof.get("publish", {}).get("result", {})
                serving = proof.get("production", {})
                if (accepted.get("commit") and accepted["commit"] == published.get("new") == serving.get("commit")
                        and accepted.get("artifact_sha256")
                        and accepted["artifact_sha256"] == published.get("artifact_sha256") == serving.get("artifact_sha256")
                        and accepted.get("verification") == published.get("disposable_verification")
                        and accepted.get("combined_acceptance") == published.get("combined_acceptance")):
                    for delta, resolution in accepted.get("deltas", {}).items():
                        result = proof.get("acceptances", {}).get(resolution["issue"], {})
                        if (result.get("report", {}).get("outcome") == "passed"
                                and result.get("artifact_sha256") == accepted["artifact_sha256"]
                                and result.get("generation") == serving.get("generation")):
                            completed.add(delta)
                continue
            if record["stage"] != "recovered":
                continue
            disposition = proof.get("source_disposition")
            if not isinstance(disposition, dict) or not isinstance(disposition.get("deltas"), dict):
                raise ValueError("recovered publication lacks retained deltas")
            if len(disposition["deltas"]) != len(record["members"]):
                raise ValueError("recovered publication lacks complete member dispositions")
            for delta, member in disposition["deltas"].items():
                if (delta in pending or member.get("id") != delta
                        or member.get("status") not in ("unresolved", "resolved")):
                    raise ValueError("invalid historical source delta")
                pending[delta] = (record["id"], member)
        pending = {delta: member for delta, member in pending.items() if delta not in completed}
        if not pending:
            return
        proof = batch["proof"]
        reconciliation = proof.get("source_reconciliation") or {}
        verified = proof.get("verify", {}).get("result", {})
        resolutions = reconciliation.get("deltas", {})
        if (not isinstance(resolutions, dict) or set(resolutions) != set(pending)
                or reconciliation.get("commit") != input["source"]
                or reconciliation.get("artifact_sha256") != input["artifact_sha256"]
                or reconciliation.get("verification") != input["disposable_verification"]
                or reconciliation.get("combined_acceptance") != input["combined_acceptance"]
                or proof.get("review", {}).get("outcome", {}).get("outcome") != "passed"):
            raise ValueError("unaccounted recovered published source deltas; recompose and review every affected member")
        members = {member["issue"]: member for member in batch["members"]}
        try:
            reviewed_links = json.loads(proof["review"]["outcome"].get("detail", "{}")).get("source_compensations", {})
        except (TypeError, ValueError, AttributeError):
            reviewed_links = {}
        if not isinstance(reviewed_links, dict):
            reviewed_links = {}
        for delta, (prior, original) in pending.items():
            resolution = resolutions[delta]
            issue = resolution["issue"]
            member = members.get(issue, {})
            result = verified.get("member_results", {}).get(issue, {})
            if (resolution["batch"] != prior or resolution.get("review") != proof["review"]["report"]
                    or resolution["commit"] != member.get("publication", {}).get("commit")
                    or resolution["mode"] not in ("retain", "compensate")
                    or (resolution["mode"] == "retain"
                        and (issue != original["issue"] or resolution["commit"] != original["commit"]))
                    or result.get("passed") is not True or not result.get("regression")):
                raise ValueError("source reconciliation does not match the tested member")
            if resolution["mode"] == "compensate":
                if reviewed_links.get(delta) != {"issue":issue, "commit":resolution["commit"],
                                                   "candidate":input["source"]}:
                    raise ValueError("source compensation lacks its exact independent review link")
            if result.get("deferred") is True:
                program = proof.get("program_results", {}).get(issue, {})
                if (program.get("state") != "succeeded"
                        or program.get("verification") != input["disposable_verification"]):
                    raise ValueError("source reconciliation requires the member program on this candidate")

    def publish(self, ident, input, batch, *, attempt=None):
        verified=batch["proof"]["verify"]
        if (batch["proof"]["accept_combined"]["report"]!=input["combined_acceptance"]
                or batch["proof"]["accept_combined"]["outcome"]["outcome"]!="passed"
                or verified["id"]!=input["disposable_verification"]
                or verified["result"]["release"]!=input["release"]
                or verified["result"]["artifact_sha256"]!=input["artifact_sha256"]
                or verified["result"]["commit"]!=input["source"]
                or input["expected_main"]!=batch["request"]["expected_main"]):
            raise ValueError("Git publication requires the exact tested release")
        # The protected batch ledger survives receiver restart. Bind the
        # original invocation and attempt to all reviewed inputs and the exact
        # canonical target; never infer a new attempt from remote availability.
        record = None
        if attempt is not None:
            record = self.ledger/("git-publication-"+identifier(ident)+".json")
            binding = {"invocation":ident, "attempt":attempt, "input":input,
                       "remote":self.git.remote, "ref":MAIN}
        reconcile = record is not None and record.exists()
        if reconcile:
            write_once(record, binding)
        else:
            self.require_source_reconciliation(input, batch)
        if not reconcile and batch.get("request", {}).get("workflow_version") in (2,3,4):
            readiness = batch["proof"]["publication-readiness"]["result"]
            if (readiness["disposable_verification"] != verified["id"]
                    or readiness["artifact_sha256"] != input["artifact_sha256"]
                    or readiness["probe_policy_sha256"] != self.production_policy_digest()
                    or self.current(self.host, readiness["selected"]["deployment"])[1] != readiness["selected"]):
                raise ValueError("production readiness changed after combined acceptance")
        self.git.publish(input["expected_main"],input["source"], reconcile=reconcile,
                         before_push=(lambda: write_once(record, binding)) if record is not None else None)
        return {"old":input["expected_main"],"new":input["source"],"artifact_sha256":input["artifact_sha256"],
                "release":input["release"],"disposable_verification":input["disposable_verification"],
                "combined_acceptance":input["combined_acceptance"]}

    def promote(self, ident, input, batch):
        if (batch.get("stage") in ("rejected", "cancelled-publication")
                or (batch["proof"].get("cancelled_publication") or {}).get("held")):
            raise ValueError("cancelled batch cannot install a published candidate")
        published=batch["proof"]["publish"]
        if (published["id"]!=input["git_publication"] or published["result"]["new"]!=input["source"]
                or published["result"]["artifact_sha256"]!=input["artifact_sha256"]
                or published["result"]["disposable_verification"]!=input["disposable_verification"]):
            raise ValueError("production requires the confirmed canonical publication")
        plan=read(self.plan_path(batch))
        target=plan["targets"]["production"]
        stage=target["stage"]
        if (input["previous"]!=target["baseline"] or input["expected_generation"]!=target["baseline"]["generation"]
                or stage["artifact_sha256"]!=input["artifact_sha256"] or plan["source"]!=input["source"]
                or published["result"]["release"]!={"release_id":stage["publication"],
                                                     "manifest_sha256":stage["manifest_sha256"]}):
            raise ValueError("production plan differs from the published batch")
        existing=read(self.host/"journal.json")["transactions"].get(self.transaction(ident))
        if not existing:
            if self.git.head()!=input["source"]:
                raise ValueError("canonical main moved before production installation")
            # A publisher from an older runtime may have settled before the
            # new reconciliation gate was installed. Hold a new activation,
            # but let the existing signed transaction reconcile normally.
            self.require_source_reconciliation({
                "source":input["source"], "artifact_sha256":input["artifact_sha256"],
                "disposable_verification":input["disposable_verification"],
                "combined_acceptance":published["result"].get("combined_acceptance"),
            }, batch)
            if batch.get("request", {}).get("workflow_version") == 4:
                self.require_runtime_baseline(plan, target["baseline"])
            if "launchers" in plan and self.launcher_for(self.host, target["baseline"]["schema_version"],
                                                         stage["schema_version"]) != plan["launchers"]["production"]:
                raise ValueError("production launcher changed after publication")
        return {"selected":self.install(ident,stage,target["baseline"])}

    def confirmed(self, host, transaction, release):
        journal=read(host/"journal.json")
        state=journal["transactions"].get(transaction,{})
        if (state.get("phase")!="confirmed" or state["target"]["release_id"]!=release
                or journal["selected"]!=state["target"]):
            raise ValueError("launcher did not confirm the original batch switch")
        return state

    def install(self, ident, stage, baseline, *, rollback=False):
        tx=self.transaction(ident)
        journal=read(self.host/"journal.json")
        if tx not in journal["transactions"]:
            if self.current(self.host,baseline["deployment"])[1]!=baseline:
                raise ValueError("installed generation or source changed before batch activation")
        elif journal["transactions"][tx]["phase"]=="confirmed":
            self.confirmed(self.host,tx,stage["publication"])
            return self.current(self.host,ident)[1]
        elif journal["transactions"][tx]["phase"] in ("aborted","failed","restored","rolled-back"):
            raise ValueError("original signed batch switch did not take effect")
        selected=journal["selected"]
        for folder,name,sha in (
            ("artifacts",stage["artifact_sha256"],stage["artifact_sha256"]),
            ("releases",stage["release_evidence_sha256"]+".json",stage["release_evidence_sha256"]),
        ):
            install_staged_file(self.coordinator/folder/name,self.host/folder/name,sha)
        doc=self.host/"approvals"/(tx+".json")
        approval={"version":1,"action":"rollback" if rollback else "activate","transaction_id":tx,
                  "host_id":self.config["host_id"],"hub_id":self.config["hub_id"],
                  "expected_generation":baseline["generation"],"dataset_id":selected["dataset_id"],
                  "release_id":stage["publication"],"manifest_sha256":stage["manifest_sha256"],
                  "release_evidence_sha256":stage["release_evidence_sha256"]}
        changes_schema=stage.get("schema_version",baseline["schema_version"])!=baseline["schema_version"]
        managed=self.side=="production" or changes_schema
        if changes_schema:
            approval["dataset_id"]="batch-data-"+digest(tx)[:36]
        if managed:
            approval["drain_seconds"]=self.policy.get("drain_seconds",30)
        write_once(doc,approval)
        signature=doc.with_suffix(".sig")
        if not signature.exists():
            with tempfile.TemporaryDirectory(dir=doc.parent) as temp:
                pending=Path(temp)/"approval.sig"
                subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",self.key,
                                "-in",doc,"-out",pending],check=True,timeout=5)
                os.replace(pending,signature)
        if not managed:
            subprocess.run(["/usr/bin/python3","-B",self.host/"bootstrap/launcher_bootstrap.py",self.host,
                            "exec","submit",doc,signature],check=True,capture_output=True,timeout=90)
        else:
            api=self.core if self.side=="production" else Client(
                "http://127.0.0.1:"+str(self.config["port"]),(self.host/"service.token").read_text().strip())
            self.native.activate_managed(api,approval)
        confirmed=self.confirmed(self.host,tx,stage["publication"])
        if confirmed["target"]["artifact_sha256"]!=stage["artifact_sha256"]:
            raise ValueError("installed batch artifact differs from approved release")
        return self.current(self.host,ident)[1]

    def retain_source_disposition(self, effect, batch, resolution, selected):
        # The local receipt is the immutable initial disposition. Core retains
        # the authoritative status of each delta separately from recovery replay.
        publication = batch["proof"]["publish"]
        members = [
            {"issue": member["issue"], "placement": member.get("placement"),
             "case_manifest": member.get("case_manifest"),
             "publication_receipt": member.get("publication_receipt"),
             "publication": member["publication"]}
            for member in batch["members"]
        ]
        deltas = {}
        for member in members:
            commit = member["publication"]["commit"]
            # This ID identifies one affected member of this publication, not
            # an assertion that its entire patch is still absent from installation.
            delta = "delta-" + digest([batch["id"], publication["id"], member["issue"], commit])[:58]
            deltas[delta] = {"id": delta, "issue": member["issue"], "commit": commit,
                             "status": "unresolved"}
        record = {
            "version": 1,
            "batch": batch["id"],
            "batch_job": batch["request"].get("batch_job"),
            "revision": batch["request"].get("revision"),
            "published": {"invocation": publication["id"], **publication["result"]},
            "recovery": {"operation": effect, "resolution": resolution, "selected": selected},
            "members": members,
            "deltas": deltas,
        }
        # Publication is a historical fact, not an observation of current main.
        # Persist before acknowledging the switch; never mutate Git or membership.
        path = self.ledger/identifier(batch["id"])/("source-disposition-"+identifier(effect)+".json")
        write_once(path, record)
        return {"resolution": resolution, "selected": selected, "source_disposition": record}

    def recover(self, ident, input, batch):
        prior=input["previous"]
        reconciliation = batch["proof"].get("routine_recovery")
        effect = ident
        if reconciliation and reconciliation["request"] == batch["proof"]["recovery_request"]:
            effect = identifier(reconciliation["operation"])
        previous_recovery=read(self.host/"journal.json")["transactions"].get(self.transaction(effect))
        if previous_recovery and previous_recovery["phase"]=="confirmed":
            self.confirmed(self.host,self.transaction(effect),prior["release"])
            return self.retain_source_disposition(effect,batch,"restored",self.current(self.host,effect)[1])
        _, selected=self.current(self.host,effect)
        if all(selected[k]==prior[k] for k in ("generation","release","artifact_sha256","commit")):
            return self.retain_source_disposition(effect,batch,"no-effect",selected)
        previous=batch["proof"]["promote"]
        if (not self.policy.get("compatible_rollback") or selected["artifact_sha256"]!=input["artifact_sha256"]
                or selected["generation"]!=prior["generation"]+1 or selected["schema_version"]!=prior["schema_version"]):
            raise ValueError("production recovery needs a separately authorized forward or rollback plan")
        switched=self.confirmed(self.host,self.transaction(previous["id"]),selected["release"])
        if switched["previous"]["release_id"]!=prior["release"]:
            raise ValueError("serving release has a different rollback predecessor")
        target=switched["previous"]
        stage={"publication":target["release_id"], "manifest_sha256":target["manifest_sha256"],
               "release_evidence_sha256":target["release_evidence_sha256"],"artifact_sha256":target["artifact_sha256"]}
        restored=self.install(effect,stage,selected,rollback=True)
        return self.retain_source_disposition(effect,batch,"restored",restored)


    def clean(self, ident, input, batch):
        plan=read(self.plan_path(batch))
        proof=batch["proof"]
        if (input["source"]!=plan["source"] or input["artifact_sha256"]!=plan["artifact_sha256"]
                or any(report["report"]["outcome"]!="passed" for report in proof["acceptances"].values())
                or len(proof["acceptances"])!=len(batch["members"])):
            raise ValueError("batch cleanup requires every production acceptance and the retained build")
        states=plan["targets"]["production"]
        stage=states["stage"]
        for record in (stage,states["baseline"]):
            name=record["artifact_sha256"]
            try:
                verified=self.native.inspect_artifact(self.host,name)
            except FileNotFoundError as error:
                raise ValueError("serving or rollback input is unavailable") from error
            if verified!=name:
                raise ValueError("serving or rollback input differs from its retained digest")
        dataset=self.coordinator/"datasets"/identifier(plan["build_dataset"])
        build=identifier(plan["build"])
        scratch=dataset/"build"/("call-"+build)
        binary=self.host/"artifacts"/stage["artifact_sha256"]
        record=self.plan_path(batch).with_name("cleanup.json")
        if not record.exists():
            used=0
            if scratch.exists():
                used=int(subprocess.check_output(["du","-sb","--",scratch],timeout=10).split()[0])
            write_once(record,{"build":build,"artifact_sha256":input["artifact_sha256"],"bytes":used})
        retained=read(record)
        if retained["build"]!=build or retained["artifact_sha256"]!=input["artifact_sha256"]:
            raise ValueError("cleanup retry differs from retained inputs")
        subprocess.run([binary,"reclaim-batch-build",dataset,build,input["artifact_sha256"]],
                       check=True,capture_output=True,timeout=45)
        if scratch.exists():
            raise ValueError("batch build scratch remains")
        stats=os.statvfs(dataset)
        return {**retained,"state":"removed","available_bytes":stats.f_bavail * stats.f_frsize}
