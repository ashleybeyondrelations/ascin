"""Reconcile batch delivery on a private pair of local rehearsal targets."""
import hashlib
from pathlib import Path
import subprocess

from ascin_flow import Client
from disposable_setup import host_config
from enroll import credential, enroll, enroll_disposable_approver, enroll_native_delivery
from runtime_install import read
from utility_enrollment import provision_disposable


RECEIVERS = {"disposable":"rehearsal-disposable", "production":"rehearsal-production"}


class Rehearsal:
    def __init__(self, config, core):
        config = config.resolve(strict=True)
        self.root = config.parent
        if self.root.stat().st_mode & 0o077 or config.stat().st_mode & 0o077:
            raise ValueError("rehearsal setup requires a private profile and directory")
        profile = read(config)
        if (not {"disposable", "production", "canonical_remote"} <= set(profile)
                or set(profile) - {"disposable", "production", "canonical_remote", "production_observation_reads",
                                   "scripted_worker", "sibling_rehearsal"}):
            raise ValueError("rehearsal profile requires two local targets and a local Git remote")
        self.production_observation_reads = profile.get("production_observation_reads")
        self.scripted_worker = None
        if "scripted_worker" in profile:
            from vm_slot import SCRIPTED_WORKER_FILES
            folder = self.local(profile["scripted_worker"],exists=True)
            for name in SCRIPTED_WORKER_FILES:
                script = folder/name
                if (not script.is_file() or script.resolve(strict=True).parent != folder
                        or script.stat().st_size > 131072):
                    raise ValueError("the rehearsal needs bounded worker scripts inside its private directory")
            self.scripted_worker = folder
        self.sibling_rehearsal = profile.get("sibling_rehearsal", False)
        if (type(self.sibling_rehearsal) is not bool
                or (self.sibling_rehearsal and self.scripted_worker is None)):
            raise ValueError("sibling rehearsal requires the private scripted worker")
        self.hosts = {side:self.local(profile[side]["host"], exists=True) for side in RECEIVERS}
        if any(a.is_relative_to(b) for a in self.hosts.values() for b in self.hosts.values() if a != b) or (
                len(set(self.hosts.values())) != 2):
            raise ValueError("batch rehearsal targets must be distinct and isolated")
        self.identities = {side:profile[side]["hub"] for side in RECEIVERS}
        if len(set(self.identities.values())) != 2:
            raise ValueError("batch rehearsal requires separate Core databases")
        self.remote = self.local(profile["canonical_remote"], exists=True)
        if any(self.remote.is_relative_to(host) or host.is_relative_to(self.remote) for host in self.hosts.values()):
            raise ValueError("rehearsal Git storage must be separate from the targets")
        result = subprocess.run(["git", "--git-dir", self.remote, "rev-parse", "--is-bare-repository"],
                                capture_output=True, text=True, check=True, timeout=5)
        if result.stdout.strip() != "true":
            raise ValueError("rehearsal publication requires a local bare Git repository")
        self.clients = {}
        ports, tokens = set(), set()
        for side, host in self.hosts.items():
            identity = read(host/"host.json")
            repository = self.local(Path(identity["repository"]),exists=True)
            for relative in ("service.token", "journal.json"):
                if (host/relative).resolve(strict=True).parent != host:
                    raise ValueError("rehearsal control files must belong to their target")
            if identity["port"] in ports or (repository/".git").resolve() == self.remote:
                raise ValueError("rehearsal needs separate ports and a separate Git publication target")
            ports.add(identity["port"])
            token_file = host/"service.token"
            if token_file.stat().st_mode & 0o077:
                raise ValueError("rehearsal control credentials must be private")
            token = token_file.read_text().strip()
            if not token or token in tokens:
                raise ValueError("rehearsal targets require independent control credentials")
            tokens.add(token)
            self.clients[side] = Client("http://127.0.0.1:"+str(identity["port"]), token)
        self.admin = self.clients["production"]
        if core.rstrip("/") != self.admin.url:
            raise ValueError("batch rehearsal must use the isolated coordinating target")
        self.keys = self.local("credentials")
        self.keys.mkdir(mode=0o700, exist_ok=True)
        if self.keys.stat().st_mode & 0o077:
            raise ValueError("rehearsal credentials require private storage")
        self.selection = None
        self.journals = [host/"journal.json" for host in self.hosts.values()]
        self.disposable_selection = None
        self.confirmed = None

    def changed(self):
        return self.journal_revision() != self.confirmed

    def journal_revision(self):
        return tuple(path.stat().st_mtime_ns for path in self.journals)

    def local(self, path, *, exists=False):
        path = (self.root/path).resolve(strict=exists)
        if path == self.root or not path.is_relative_to(self.root):
            raise ValueError("rehearsal paths must resolve inside the private rehearsal directory")
        return path

    def validate_receiver(self, args, hosts, batch_policy, disposable_policy):
        if (hosts != self.hosts or args.receiver != RECEIVERS.get(args.batch_side)
                or batch_policy.get("canonical_remote") != str(self.remote)):
            raise ValueError("receiver does not match the isolated rehearsal targets and Git remote")
        if self.production_observation_reads is not None:
            existing = batch_policy.get("production_observation_reads", self.production_observation_reads)
            if existing != self.production_observation_reads:
                raise ValueError("receiver production observations differ from the shared rehearsal catalog")
            batch_policy["production_observation_reads"] = self.production_observation_reads
        for path in (args.state, args.approvals, args.batch_ledger, batch_policy["signing_key"]):
            self.local(Path(path).resolve())
        if disposable_policy:
            for name in ("staging_root", "approval_key"):
                self.local(Path(disposable_policy[name]).resolve())
            if pool := disposable_policy.get("fresh_pool"):
                for name in ("root", "approval_key"):
                    self.local(Path(pool[name]).resolve())
                if guest := pool.get("container") or pool.get("vm"):
                    self.local(Path(guest["root"]).resolve(), exists=True)
        if runtime := batch_policy.get("flow_runtime"):
            # Runtime units must bring their own enrolled, disposable-only control.
            self.local(Path(runtime["root"]).resolve())
            if runtime.get("hub") != self.identities[args.batch_side]:
                raise ValueError("Flow runtime points to a different rehearsal hub")

    def reconcile(self, definition):
        revision = self.journal_revision()
        if any(read(path)["pending"] for path in self.journals):
            raise TimeoutError("waiting for the selected rehearsal targets to settle")
        current = self.admin.call("GET", "/hub")
        selection = tuple(current[name] for name in ("hub", "release", "generation", "dataset"))
        if current["draining"]:
            raise TimeoutError("rehearsal coordinator is updating")
        disposable = self.clients["disposable"]
        observed = disposable.call("GET", "/hub")
        serving = tuple(observed[name] for name in ("hub", "release", "generation", "dataset"))
        if observed["draining"]:
            raise TimeoutError("rehearsal disposable is updating")
        if selection != self.selection:
            for side, client in self.clients.items():
                host_config(client.url, {"host":self.hosts[side], "hub":self.identities[side]}, client)
            utility = provision_disposable(self.hosts["production"], self.admin, current)
            enroll(self.admin.url, self.keys, definition, admin=self.admin)
            for name in RECEIVERS.values():
                spec = {"endpoint":f"https://{name}.invalid", "credential_ref":name.replace("-","_"),
                        "expected_site":name}
                self.admin.call("PUT", f"/connectors/{name}/1", spec)
                token = credential(self.keys, name)
                self.admin.call("PUT", f"/receivers/{name}/credential",
                                {"token_sha256":hashlib.sha256(token.encode()).hexdigest()})
            enroll_native_delivery(self.admin.url,self.keys,RECEIVERS["disposable"],RECEIVERS["production"],
                                   admin=self.admin)
            enroll_disposable_approver(self.admin.url,self.keys,RECEIVERS["disposable"],admin=self.admin)
            self.utility = utility
            self.selection = selection
        if observed["hub"] != self.identities["disposable"]:
            raise ValueError("batch rehearsal disposable changed Core identity")
        if serving != self.disposable_selection:
            provision_disposable(self.hosts["disposable"], disposable, observed)
            self.disposable_selection = serving
        for name in RECEIVERS.values():
            receiver = Client(self.admin.url+"/receivers/"+name, (self.keys/name).read_text().strip())
            binding = next(item for item in receiver.call("GET", "/connectors") if item["revision"] == 1)
            if binding["revoked"] or binding["serving"] not in (None,1):
                raise ValueError("rehearsal receiver has an incompatible binding")
            if not binding["healthy"] or binding["reported_site"] != name:
                raise TimeoutError(f"waiting for {name} to confirm its rehearsal binding")
            if binding["serving"] is None:
                self.admin.call("PUT", f"/connectors/{name}/1/select", {"expected_serving":None})
        if self.journal_revision() != revision:
            raise TimeoutError("rehearsal selection changed during setup")
        self.confirmed = revision
        return self.utility
