"""Exercise two actual signed installations in enrolled QEMU guests.

Supply retained releases whose reviewed Flow package supports scoped enrollment
with --profile. Core approval keys are minted only for the rehearsal. No live
receiver policy or production service state is modified.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"flow"))
from fresh_disposable import CapacityUnavailable, Pool
from runtime_install import atomic_record, read


def exercise(config, template, work, releases, *, backend="vm"):
    work.mkdir(mode=0o700,parents=True,exist_ok=True)
    storage=work/"reservations"
    storage.mkdir(exist_ok=True)
    repository=Path(read(template/"host.json")["repository"])
    key=work/"approval.pem"
    if not key.exists():
        subprocess.run(["openssl","genpkey","-algorithm","ed25519","-out",key],check=True)
    pool_cfg={"root":str(storage),"approval_key":str(key),"ports":[48121,48122],backend:config}
    def pool():
        return Pool(pool_cfg,template,template.parent/"production",repository)
    cases=["vm-case-a","vm-case-b","vm-case-c"]
    selection=read(template/"launcher-selection.json")["default"]
    def install(i):
        evidence_file=releases[i%2]
        release=read(evidence_file)
        manifest=release["manifest"]
        artifact,commit=manifest["artifact_sha256"],manifest["source"]["commit"]
        issue=cases[i]
        publication=release["release_id"]
        owner=pool()
        host=owner.reserve(issue,publication)
        print("Preparing",issue,host.name,flush=True)
        owner.stage_launcher(host,selection)
        if not (host/"artifacts"/artifact).exists():
            shutil.copy2(template/"artifacts"/artifact,host/"artifacts"/artifact)
        shutil.copy2(evidence_file,host/"releases"/evidence_file.name)
        guest=owner.vm(host)
        db=guest.initialize(repository,commit,artifact,selection,manifest["schema_version"])
        print("Prepared",issue,flush=True)
        doc={"version":1,"action":"activate","transaction_id":issue+"-install","host_id":host.name,
             "hub_id":host.name,"expected_generation":0,"release_id":publication,
             "manifest_sha256":hashlib.sha256(json.dumps(manifest,sort_keys=True,separators=(",",":"),ensure_ascii=False).encode()).hexdigest(),
             "release_evidence_sha256":evidence_file.stem,"dataset_id":"fresh","dataset_sha256":db,
             "required_launcher_sha256":selection}
        signed=host/"signed.json"
        sig=host/"signed.sig"
        atomic_record(signed,doc)
        subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",key,"-in",signed,"-out",sig],check=True)
        guest.activate(signed,sig)
        component=guest.stage(repository,commit)
        state=guest.rpc("inspect",{"release":publication,"artifact_sha256":artifact})
        installed=guest.install(doc["transaction_id"],component,state["generation"])
        assert installed["serving"]["component"]==component["sha256"]
        guest.call("PUT","/jobs/"+issue+"-marker",{"receiver":"ascin.coordination","job_type":"ascin.case.v1"})
        marker=guest.call("GET","/jobs/"+issue+"-marker")
        assert marker["id"]==issue+"-marker"
        assert marker["source_commits"]["coordination-source"]==commit
        proof={"issue":issue,"publication":publication,"slot":host.name,"artifact":artifact,"commit":commit,
               "hub":state["hub"],"generation":state["generation"],"component":installed,
               "disposable_vm":guest.verify_instance()}
        atomic_record(work/(issue+".json"),proof)
        return proof
    def target(proof):
        current=pool()
        slot=current.reserve(proof["issue"],proof["publication"],expected_slot=proof["slot"])
        return current.vm(slot)
    with ThreadPoolExecutor(max_workers=2) as threads:
        a,b=threads.map(install,[0,1])
    assert a["hub"]!=b["hub"] and a["disposable_vm"]["instance"]!=b["disposable_vm"]["instance"]
    assert a["commit"]!=b["commit"]
    assert (a["artifact"],a["component"]["serving"]["component"]) != (
        b["artifact"],b["component"]["serving"]["component"])
    try:
        pool().reserve(cases[2],a["publication"])
    except CapacityUnavailable:
        pass
    else:
        raise AssertionError("third case acquired an occupied slot")
    assert install(0)==a
    peer=target(b)
    assert peer.call("GET","/hub")["release"]==b["publication"]
    original=target(a)
    from urllib.error import HTTPError
    def absent(guest, marker):
        try:
            guest.call("GET","/jobs/"+marker+"-marker")
        except HTTPError as error:
            assert error.code==404
        else:
            raise AssertionError("a case could read another case's marker")
    absent(original,b["issue"])
    original_state=original.call("GET","/hub")
    registry=original.rpc("registry",original_state,[{"id":"utility.match-observation.v1","definition":{"input":{"value":1},"expected":{"value":1}}}])
    reset=pool().release(a["issue"],a["publication"])
    assert reset["released"] and not original.guest.folder.exists()
    assert reset["instance"]==a["disposable_vm"]
    assert peer.call("GET","/hub")["generation"]==b["generation"]
    c=install(2)
    absent(target(c),a["issue"])
    assert read(work/"vm-case-a.json")==a
    for item in (b,c):
        assert pool().release(item["issue"],item["publication"])["released"]
    atomic_record(work/"evidence.json",{"first":a,"peer":b,"reused":c,"first_reset":reset,
                                        "registry":registry,"queued":True,"replayed":True})
    print("Verified both guests, queueing, restart/replay and release",flush=True)


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("vm",type=Path)
    cli.add_argument("template",type=Path)
    cli.add_argument("work",type=Path)
    cli.add_argument("releases",nargs=2,type=Path)
    cli.add_argument("--container",action="store_true")
    args=cli.parse_args()
    os.umask(0o077)
    exercise(read(args.vm),args.template.resolve(),args.work.resolve(),args.releases,
             backend="container" if args.container else "vm")
