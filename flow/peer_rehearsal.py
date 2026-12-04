"""Drive real sibling leases from a scripted, private batch acceptance program."""
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError

from ascin_flow import digest
from fresh_disposable import CapacityUnavailable, ResetPending
from native_batch import activate_staged_guest, write_once
from runtime_install import read


ACTIONS = ("peer-start", "peer-observe", "peer-enroll", "peer-reset")
REGISTRY_CHECK = {"id":"utility.match-observation.v1",
                  "definition":{"input":{"value":1},"expected":{"value":1}}}


class PeerRehearsal:
    def __init__(self, pool, coordinator):
        if len(pool.ports) != 3:
            raise ValueError("the isolated peer rehearsal needs one batch slot and two sibling slots")
        self.pool, self.coordinator = pool, coordinator
        self.pending = {}
        self.executor = ThreadPoolExecutor(max_workers=2)

    @staticmethod
    def issue(binding, peer):
        if peer not in ("first", "second", "queued"):
            raise ValueError("select a peer from the scripted lifecycle rehearsal")
        return "rehearsal-peer-"+digest([binding["batch"],binding["issue"],binding["target"]["fresh_target"],
                                         binding["target"]["disposable_vm"],peer])[:32]

    def execute(self, binding, lease, request):
        action, arguments = request["action"], request["arguments"]
        if action not in ACTIONS or not isinstance(arguments,dict):
            raise ValueError("unknown scripted peer operation")
        fields = {"peer","absent"} if action == "peer-observe" and "absent" in arguments else {"peer"}
        if set(arguments) != fields:
            raise ValueError("scripted peer operations use only their enrolled peer labels")
        issue = self.issue(binding,arguments["peer"])
        expected = (self.issue(binding,arguments["absent"]) if "absent" in arguments else None)
        parent = binding["target"]["fresh_target"]
        stage = lease["stage"]
        publication = stage["publication"]
        slot = self.pool.slot(issue,publication)
        if action == "peer-reset":
            self.finish(self.pool.root/slot)
            if not ((self.pool.root/slot).is_dir() or self.pool.release_record(slot).is_file()):
                raise ValueError("the scripted peer has no reservation to reset")
            reset = self.pool.release(issue,publication,parent=parent)
            return {"reset":reset}
        try:
            host = self.pool.reserve(issue,publication,parent=parent,purpose="rehearsal-peer",
                                     expected_slot=None if action == "peer-start" else slot)
        except CapacityUnavailable:
            if action == "peer-start":
                return {"queued":True,"issue":issue,"publication":publication}
            raise
        saved = host/"rehearsal-serving.json"
        if action == "peer-start" and not saved.exists():
            self.start(host,issue,lease)
        self.finish(host)
        if not saved.exists():
            raise TimeoutError("waiting for the scripted peer to finish installation")
        guest = self.pool.vm(host)
        proof = read(saved)
        state = guest.rpc("inspect",{"release":proof["release"],"artifact_sha256":proof["artifact_sha256"]})
        if (state["hub"],state["generation"],guest.verify_instance()) != (
                proof["hub"],proof["generation"],proof["instance"]):
            raise ValueError("scripted peer no longer serves the recorded lease")
        observed = guest.observe({"sha256":proof["runtime"]["component"],"source":proof["commit"]},proof["generation"])
        if observed["serving"] != proof["runtime"]:
            raise ValueError("scripted peer no longer serves its recorded Flow runtime")
        if action == "peer-enroll":
            registry = guest.rpc("registry", state, [REGISTRY_CHECK])
            return {"proof":proof,"registry":registry}
        if expected is not None:
            try:
                guest.call("GET","/jobs/"+expected)
            except HTTPError as error:
                if error.code != 404:
                    raise
            else:
                raise ValueError("a scripted peer read another reservation's marker")
        return {"queued":False,"proof":proof,"absent":expected,"signer":state.get("tool_approval_sha256")}

    def start(self, host, issue, lease):
        if host not in self.pending:
            self.pending[host] = self.executor.submit(self.install,host,issue,lease)
        self.finish(host)

    def finish(self, host):
        if future := self.pending.get(host):
            if not future.done():
                raise TimeoutError("waiting for the signed scripted peer installation")
            del self.pending[host]
            future.result()

    def install(self, host, issue, lease):
        stage, source = lease["stage"], lease["binding"]["source"]
        guest = activate_staged_guest(self.pool,host,self.coordinator,stage,source,lease["launcher"],issue)
        state = guest.rpc("batch-selection",issue)
        if any(state[key] != value for key,value in {
            "release":stage["publication"], "artifact_sha256":stage["artifact_sha256"],
            "commit":source, "manifest_sha256":stage["manifest_sha256"], "schema_version":stage["schema_version"],
        }.items()):
            raise ValueError("scripted peer installed a different reviewed release")
        component = guest.stage(self.pool.repository,source)
        if lease["binding"]["component"] and component != lease["binding"]["component"]:
            raise ValueError("scripted peer installed a different Flow package")
        runtime = guest.install(issue,component,state["generation"])
        marker = guest.call("PUT","/jobs/"+issue,{"receiver":"ascin.coordination","job_type":"ascin.case.v1"})
        if marker["source_commits"]["coordination-source"] != source:
            raise ValueError("scripted peer opened a job outside the reviewed source pin")
        write_once(host/"rehearsal-serving.json",{
            "issue":issue,"slot":host.name,"hub":state["target_hub"],"generation":state["generation"],
            "release":state["release"],"artifact_sha256":state["artifact_sha256"],"commit":source,
            "instance":guest.verify_instance(),"runtime":runtime["serving"],
        })

    def reclaim(self, parent):
        for slot in self.pool.reservations():
            if slot.get("parent") == parent:
                future = self.pending.get(self.pool.root/slot["slot"])
                if future and not future.done():
                    raise ResetPending("waiting for the scripted peer installation to settle")
                self.pool.release(slot["issue"],slot["publication"],parent=parent)
                self.pending.pop(self.pool.root/slot["slot"],None)
