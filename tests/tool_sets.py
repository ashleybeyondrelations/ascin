"""Exercise pinned dependencies and staged tool-set rollout through the HTTP API."""
from contextlib import closing
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

from git_pin import PROJECT, hub
from provisioning import reject
sys.path.insert(0,str(PROJECT / "examples"))
from receiver import request as receiver_request

PRIMARY, PEER = "ascin.coordination", "ascin.tool-peer"
PRODUCE, CONSUME = "probe.produce.v1", "probe.consume.v1"


def wait(api, ident, wanted="succeeded"):
    end = time.monotonic() + 20
    while time.monotonic() < end:
        receipt = api("/invocations/" + ident)
        if receipt["state"] == wanted:
            return receipt
        if receipt["state"] not in ("running", "queued", "waiting"):
            raise AssertionError(receipt)
        time.sleep(.04)
    raise TimeoutError(ident)


def candidates(api, job):
    pin = job["source_commits"]["coordination-source"]
    proposals = []
    for version in (1, 2):
        ident = "source-pair-" + str(version)
        patches = []
        for name in ("set_producer.py", "set_consumer.py"):
            path = "examples/" + name
            text = (PROJECT / path).read_text()
            if version == 1:
                text = text.replace('"format": 2', '"format": 1').replace('!= 2', '!= 1').replace(
                    '"accepted_format": 2', '"accepted_format": 1')
            patches.extend(difflib.unified_diff([], text.splitlines(True), "/dev/null", "b/" + path))
        api("/invocations/" + ident, {"job": job["id"], "tool": "source.apply.v1",
                                     "input": {"base": pin, "patch": "".join(patches)}})
        proposals.append((ident, wait(api, ident)["result"]["commit"]))
    return proposals


def exercise(repo, state, stage, proposals=None):
    private, public = stage / "signing.pem", stage / "approval.pub"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", private], check=True)
    subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", public], check=True)
    os.environ["ASCIN_TOOL_APPROVAL_KEY"] = str(public)

    def open_job(api, receiver, kind):
        return api("/jobs/" + secrets.token_hex(8), {"receiver": receiver, "job_type": kind})

    def submit(api, ident, job, tool, payload):
        return api("/invocations/" + ident, {"job": job["id"], "tool": tool, "input": payload})

    def call(api, ident, job, tool, payload, wanted="succeeded"):
        submit(api, ident, job, tool, payload)
        return wait(api, ident, wanted)

    def signed(api, ident, job, tool_set, generation):
        digest = api("/tool-sets/" + tool_set)["manifest_sha256"]
        document = {"action": "toolset.activate.v1", "invocation": ident, "receiver": job["receiver"],
                    "tool_set": tool_set, "manifest_sha256": digest, "expected_generation": generation}
        return {"tool_set": tool_set, "expected_generation": generation, "signature": signature(document)}

    def signature(document):
        body, detached = stage / "request.json", stage / "request.sig"
        body.write_bytes(json.dumps(document, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode())
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", private,
                        "-in", body, "-out", detached], check=True)
        return detached.read_bytes().hex()

    def retire(api, target, ident, expected=None):
        doc = {"action":"release.retire-tool.v1","invocation":ident,"publication":target}
        receipt = call(api,ident,retirement,doc["action"],{"publication":target,"signature":signature(doc)},
                       "failed" if expected else "succeeded")
        if expected:
            assert expected in receipt["detail"], receipt

    secret = secrets.token_hex(32)
    def run_peer(api, *options):
        subprocess.run([sys.executable,"-B",PROJECT/"examples/receiver.py",api.url+"/receivers/"+PEER,
                        repo,stage/"peer.sqlite",*options],check=True,env=dict(os.environ,ASCIN_RECEIVER_TOKEN=secret))

    def accept(api, ident, job, tool_set, generation):
        return call(api, ident, job, "toolset.activate.v1", signed(api, ident, job, tool_set, generation))

    def confirm(api, ident, job, tool_set, generation, wanted="succeeded"):
        return call(api, ident, job, "toolset.confirm.v1", {"tool_set": tool_set, "generation": generation}, wanted)

    def binding(api, receiver):
        return api("/tool-set-bindings/" + receiver)

    def verify(api, parent, tool_set, format):
        assert parent["tool_set"] == tool_set
        receipt = api("/invocations/" + parent["result"]["dependent_invocation"])
        assert receipt["tool_set"] == tool_set and receipt["tool"] == CONSUME
        assert parent["result"]["producer"]["format"] == format
        assert parent["result"]["consumer"]["accepted_format"] == format
        assert receipt["result"] == parent["result"]["consumer"]
        manifest = api("/tool-sets/" + tool_set)["manifest"]
        assert [parent["implementation"]["revision"], receipt["implementation"]["revision"]] == [
            entry["id"] for entry in manifest["members"]]
        return receipt

    with hub(repo, state) as api:
        retirement = open_job(api, PRIMARY, "ascin.retirement.v1")
        publisher = open_job(api, PRIMARY, "ascin.tool-set-release.v1")
        tester = open_job(api, PRIMARY, "ascin.tool-set-release.v1")
        peer = open_job(api, PEER, "ascin.tool-set-release.v1")
        caller = open_job(api, PRIMARY, "ascin.pipeline.v1")
        peer_caller = open_job(api, PEER, "ascin.pipeline.v1")
        if proposals is None:
            proposals = candidates(api, open_job(api, PRIMARY, "ascin.maintenance.v2"))
        for index, (candidate, commit) in enumerate(proposals, 1):
            for role, tool in (("producer", PRODUCE), ("consumer", CONSUME)):
                r = call(api, f"{role}-{index}", publisher, "tool.publish.v1", {"tool":tool, "candidate":candidate})
                assert r["result"]["commit"] == commit
            call(api, f"set-{index}", publisher, "toolset.publish.v1",
                 {"producer":f"producer-{index}", "consumer":f"consumer-{index}"})
            call(api, f"validate-{index}", tester, "toolset.validate.v1",
                 {"tool_set":f"set-{index}", "expected_format":index})
        call(api, "mixed", publisher, "toolset.publish.v1", {"producer":"producer-2","consumer":"consumer-1"})
        call(api, "mixed-test", tester, "toolset.validate.v1", {"tool_set":"mixed","expected_format":2}, "failed")
        assert api("/tool-sets/mixed")["validations"] == []
        for name, target in (("primary", publisher), ("peer", peer)):
            accept(api, f"intend-{name}-one", target, "set-1", 0)
            assert binding(api,target["receiver"])["pending"]
            confirm(api, f"confirm-{name}-one", target, "set-1", 1)
        rejected = call(api,"reject-mixed",publisher,"toolset.activate.v1",signed(api,"reject-mixed",publisher,"mixed",1),"failed")
        assert "no successful validation" in rejected["detail"]
        assert binding(api,PRIMARY)["confirmed"] == "set-1"
        retire(api,"set-1","in-service","receiver still selects")
        retire(api,"producer-1","in-set","retained tool set")
        api("/receivers/"+PEER+"/credential",{"token_sha256":hashlib.sha256(secret.encode()).hexdigest()})
        reject(403,lambda:receiver_request(api.url,secret,"GET","/receivers/"+PRIMARY+"/binding"))
        reject(403,lambda:receiver_request(api.url,secret,"PUT","/receivers/"+PRIMARY+"/outcomes/wrong",{"attempt":"other","outcome":{}}))
        reject(401,lambda:receiver_request(api.url,secret,"GET","/registry"))
        with closing(sqlite3.connect(state/"coordination.sqlite")) as db, db:
            db.execute("UPDATE retirement_policy SET rollback_seconds=3")
        try:
            submit(api,"direct-consumer",caller,CONSUME,{"text":"direct","format":1})
        except HTTPError as error:
            assert error.code == 403
        else:
            raise AssertionError("consumer was admitted without its producer")

        held={"text":"held","hold_ms":6300}
        submit(api,"held",caller,PRODUCE,held)
        wait(api,"held","running")
        submit(api,"shorter",caller,PRODUCE,{"text":"shorter","hold_ms":2500})
        wait(api,"shorter","running")
        queued=submit(api,"queued",caller,PRODUCE,{"text":"queued"})
        assert queued["state"] == "queued" and queued["tool_set"] == "set-1"
        for label in ("expired","cancelled"):
            request={"tool":PRODUCE,"job":caller["id"],"input":{"text":label}}
            if label=="expired":request["start_by_ms"]=1
            rec=api("/invocations/"+label,request)
            if label=="cancelled":rec=api("/invocations/cancelled/cancel",{})
            assert rec["state"]==label and rec["tool_set"]=="set-1" and rec["implementation"]["revision"]=="producer-1"
        accept(api,"intend-primary-two",publisher,"set-2",1)
        accept(api,"intend-peer-two",peer,"set-2",1)
        confirm(api,"confirm-primary-two",publisher,"set-2",2)
        assert binding(api,PEER)["confirmed"] == "set-1" and binding(api,PEER)["pending"]
        submit(api,"stale-peer",peer,"toolset.confirm.v1",{"tool_set":"set-1","generation":1})
        run_peer(api)
        stale=wait(api,"stale-peer","failed")
        assert "intended" in stale["detail"]
        fresh=call(api,"new-one",caller,PRODUCE,{"text":"new"})
        verify(api,fresh,"set-2",2)
        assert api("/invocations/held")["state"] == "running"
        verify(api,wait(api,"queued"),"set-1",1)
        verify(api,call(api,"peer-old",peer_caller,PRODUCE,{"text":"peer old"}),"set-1",1)
        old=wait(api,"held")
        old_child=verify(api,old,"set-1",1)
        assert submit(api,"held",caller,PRODUCE,held)==old

        # Pause ordinary claims while the producer runs, then restart with its child still queued.
        submit(api,"restart-parent",caller,PRODUCE,{"text":"resume","hold_ms":1200})
        wait(api,"restart-parent","running")
        with closing(sqlite3.connect(state/"coordination.sqlite")) as db, db:
            db.execute("INSERT INTO rollout_gate VALUES (1,'restart-parent','[]',0)")
        waiting=wait(api,"restart-parent","waiting")
        restart_child=waiting["result"]["dependent_invocation"]
        assert api("/invocations/"+restart_child)["state"] == "queued"

    # The fixture clears the simulated process gate before starting the replacement.
    with closing(sqlite3.connect(state/"coordination.sqlite")) as db, db:
        db.execute("DELETE FROM rollout_gate")
    with hub(repo,state) as api:
        assert binding(api,PRIMARY)["confirmed"] == "set-2"
        assert binding(api,PEER)["pending"]
        preserved=verify(api,wait(api,"restart-parent"),"set-2",2)
        assert preserved["id"] == restart_child
        assert api("/invocations/held") == old
        submit(api,"peer-reconnect",peer,"toolset.confirm.v1",{"tool_set":"set-2","generation":2})
        assert receiver_request(api.url,secret,"GET","/receivers/"+PEER+"/binding")["pending"]
        run_peer(api)
        assert wait(api,"peer-reconnect")["result"]["probe"]["consumer"]["accepted_format"]==2
        retire(api,"set-1","retained-rollback","rollback window")
        time.sleep(3.1)
        retire(api,"set-1","retired-old-set")
        retire(api,"producer-1","retired-old-producer")
        refused=call(api,"retired-activation",peer,"toolset.activate.v1",signed(api,"retired-activation",peer,"set-1",2),"failed")
        assert "retired" in refused["detail"]
        assert api("/tool-sets/set-1")["manifest"] and api("/invocations/held")==old
        verify(api,call(api,"peer-new",peer_caller,PRODUCE,{"text":"peer new"}),"set-2",2)
        assert not binding(api,PEER)["pending"]
    private.unlink()
    print(json.dumps({"held":old["result"],"new":fresh["result"],"old_consumer":old_child["implementation"],
                      "resumed_consumer":preserved["id"],"peer_confirmed_after_reconnect":True,
                      "candidate_commit":proposals[1][1]}),flush=True)


if __name__ == "__main__":
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    if "--managed" in sys.argv:
        root=Path(tempfile.mkdtemp(prefix="managed-set-",dir=scratch))
        repo=Path(sys.argv[sys.argv.index("--managed")+1]).resolve()
        proof=json.loads((repo/".ascin/scratch/tool-set/maintainer-result.json").read_text())
        state=root/"state"
        state.mkdir()
        with closing(sqlite3.connect((Path(proof["state"])/"coordination.sqlite").as_uri()+"?mode=ro",uri=True)) as source, closing(sqlite3.connect(state/"coordination.sqlite")) as copy:
            source.backup(copy)
        authored=proof["assignment"]["result"]
        exercise(repo,state,root,[(proof["baseline_receipt"],proof["baseline"]),(authored["candidate"],authored["commit"])])
    else:
        with tempfile.TemporaryDirectory(prefix="tool-set-",dir=scratch) as directory:
            root=Path(directory)
            repo=root/"repo"
            (repo/"examples").mkdir(parents=True)
            subprocess.run(["git","init","-qb","main",repo],check=True)
            subprocess.run(["git","-C",repo,"-c","user.name=Fixture","-c","user.email=fixture@example.invalid",
                            "-c","commit.gpgsign=false","commit","--allow-empty","-qm","initial"],check=True)
            exercise(repo,root/"state",root)
