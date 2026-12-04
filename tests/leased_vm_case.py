"""Run a fresh, individual P3-07D.1 Flow case on a private VM-backed rehearsal.

Usage: python3 tests/leased_vm_case.py VM_PROFILE CORE_BINARY NEW_EMPTY_DIRECTORY
The environment needs a user systemd manager, the native build toolchain and an
enrolled QEMU image. --regression may name a retained independent Tester script.
By default the run stops after individual acceptance and draft placement.
--through-batch also runs the private batch and retains its terminal evidence.
"""
import argparse
import ast
from contextlib import ExitStack, closing
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
from urllib.error import URLError

PROJECT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(PROJECT/"flow"), str(PROJECT/"src")]
from ascin_flow import Client, digest, encode
from batch_approval import CanonicalGit, approve
from disposable_vm import Guest
import launcher_bundle
from leased_case_worker import ASSERTIONS, REQUEST
from leased_case_runtime import enroll_runtime
from enroll import credential, reconcile_profile
from native_release import invoke
from rehearsal_setup import RECEIVERS
from runtime_install import atomic_record


def wait(probe, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if value := probe():
                return value
        except (FileNotFoundError, URLError, ConnectionError):
            pass
        time.sleep(1)
    raise TimeoutError("isolated case rehearsal timed out")


def service(env, stack, host, side, commit, binary, repo, vm_profile):
    host.mkdir()
    paths = [host/name for name in ("approvals","releases","artifacts","launcher","bootstrap","datasets/current")]
    for path in paths:
        path.mkdir(parents=True)
    for name in ("host_journal.py","launcher_bundle.py"):
        shutil.copy2(repo/"src"/name,host/"bootstrap"/name)
    shutil.copy2(repo/"host"/"launcher_bootstrap.py",host/"bootstrap"/"launcher_bootstrap.py")
    for name in ("host_journal.py","host_launcher.py","rollout_host.py","release_check.py","migration_snapshot.py"):
        shutil.copy2(repo/"src"/name,host/"launcher"/name)
    with closing(socket.socket()) as listener:
        listener.bind(("127.0.0.1",0))
        port = listener.getsockname()[1]
    label = hashlib.sha256(str(host).encode()).hexdigest()[:12]+"-"+side
    unit = "ascin-rehearsal-"+label+".service"
    unit_path = host/unit
    execute = ["/usr/bin/python3","-B",str(host/"bootstrap"/"launcher_bootstrap.py"),str(host),"exec","serve"]
    environment = {name:env[name] for name in ("PATH","CARGO_HOME","RUSTUP_HOME","LD_LIBRARY_PATH",
                  "TMPDIR","ASCIN_CODEX_BIN","ASCIN_CODEX_HEADLESS_WORKERS","CARGO_NET_OFFLINE") if name in env}
    environment['ASCIN_RELEASE_VM_CONFIG'] = str(vm_profile)
    unit_path.write_text("[Unit]\nDescription=Isolated Ascin batch rehearsal\n[Service]\nUMask=0077\n"+
                         "ExecStart="+" ".join(json.dumps(str(arg)) for arg in execute)+"\n"+
                         "".join("Environment="+json.dumps(name+"="+value)+"\n" for name,value in environment.items()))
    atomic_record(host/"host.json",{"host_id":label,"hub_id":label,"repository":str(repo),"port":port,"unit":unit})
    atomic_record(host/"datasets/current/dataset.json",{"hub_id":label,"dataset_id":"current"})
    key = host/"signer.pem"
    subprocess.run(["openssl","genpkey","-algorithm","Ed25519","-out",key],check=True)
    subprocess.run(["openssl","pkey","-in",key,"-pubout","-out",host/"approval.pub"],check=True)
    token = secrets.token_hex(32)
    (host/"service.token").write_text(token)
    with binary.open("rb") as source:
        artifact = hashlib.file_digest(source, "sha256").hexdigest()
    shutil.copy2(binary,host/"artifacts"/artifact)
    subprocess.run([binary, "initialize-disposable", repo, host/"datasets/current"],
                   env=env, check=True, capture_output=True, text=True)
    (host/"datasets/current/artifacts").mkdir(exist_ok=True)
    os.link(host/"artifacts"/artifact, host/"datasets/current/artifacts"/artifact)
    with closing(sqlite3.connect(host/"datasets/current/coordination.sqlite")) as db,db:
        schema, = db.execute("PRAGMA user_version").fetchone()
    manifest = {"version":1,"target":"linux-x86_64","schema_version":schema,
                "artifact_sha256":artifact,"source":{"repository":str(repo),"commit":commit},
                "previous_release":None,"migrations":[],"compatible_from_schemas":[schema]}
    release = "rehearsal-baseline"
    sha = digest(manifest)
    publication = {"manifest":manifest,"release_id":release,"manifest_sha256":sha}
    evidence = {**publication,"validations":[],"rehearsals":[]}
    evidence_sha = digest(evidence)
    atomic_record(host/"releases"/(evidence_sha+".json"),evidence)
    atomic_record(host/"journal.json",{"version":1,"hub_id":label,"pending":None,"transactions":{},
        "selected":{"generation":1,"dataset_id":"current","release_id":release,"manifest_sha256":sha,
                    "release_evidence_sha256":evidence_sha,"artifact_sha256":artifact,"schema_version":schema,
                    "host_id":label}})
    archive=host/'candidate-launcher.zip'
    launcher_bundle.build(repo/'src',archive)
    checksum=hashlib.sha256(archive.read_bytes()).hexdigest()
    slot=host/'launchers'/checksum
    slot.mkdir(parents=True)
    launcher_bundle.extract(archive,checksum,slot)
    atomic_record(host/'launcher-selection.json', {'version':1,'generation':1,'pending':None,'default':checksum,'trials':{}})
    subprocess.run(["systemctl","--user","link","--runtime",unit_path],check=True)
    stack.callback(subprocess.run,["systemctl","--user","disable","--runtime",unit],capture_output=True)
    stack.callback(subprocess.run,["systemctl","--user","stop",unit],capture_output=True)
    subprocess.run(["systemctl","--user","start",unit],check=True)
    client = Client("http://127.0.0.1:"+str(port),token)
    wait(lambda: client.call("GET", "/hub"), 25)
    smoke = "rehearsal-baseline-smoke"
    publication_job = "rehearsal-baseline-publication"
    client.call("PUT","/jobs/"+publication_job,{"receiver":"ascin.coordination","job_type":"ascin.build-release.v1"})
    client.call("PUT","/jobs/"+smoke,{"receiver":"ascin.coordination","job_type":"ascin.build-release.v1"})
    # Seed only the baseline manifest. The real verifier checks the executable below.
    with closing(sqlite3.connect(host/"datasets/current/coordination.sqlite")) as db,db:
        db.execute("INSERT INTO calls(id,tool,job,state,result) VALUES(?,?,?,'succeeded',?)",
                   (release,"release.publish.v1",publication_job,encode(publication)))
    receipt = invoke(client,smoke+"-validate",smoke,"release.validate.v1",{"release_id":release})
    assert receipt["result"]["artifact_sha256"] == artifact
    return client


def prepare(root, revision, regression):
    repo = root/"source"
    repo.mkdir()
    with (root/"source.tar").open("wb") as archive:
        subprocess.run(["git","archive",revision],cwd=PROJECT,stdout=archive,check=True)
    with tarfile.open(root/"source.tar") as archive:
        archive.extractall(repo, filter="data")
    (root/"source.tar").unlink()
    path = "flow/fresh_disposable.py"
    source = (repo/path).read_text()
    # Reproduce the real earlier reset behavior on the otherwise selected source.
    historical = subprocess.check_output(["git","show","9475bda:"+path],cwd=PROJECT,text=True)
    def method(text):
        pool = next(node for node in ast.parse(text).body if isinstance(node,ast.ClassDef) and node.name=="Pool")
        return next(node for node in pool.body if isinstance(node,ast.FunctionDef) and node.name=="release")
    old, current = method(historical), method(source)
    baseline = source.splitlines(keepends=True)
    baseline[current.lineno-1:current.end_lineno] = historical.splitlines(keepends=True)[old.lineno-1:old.end_lineno]
    (repo/path).write_text("".join(baseline))
    (root/"repair.patch").write_text("".join(difflib.unified_diff(
        baseline,source.splitlines(keepends=True),fromfile="a/"+path,tofile="b/"+path)))
    if regression:
        shutil.copyfile(regression,root/"regression.py")
    else:
        (root/"regression.py").write_text(
            "import runpy, unittest\n"
            "case = runpy.run_path('tests/fresh_disposable.py')['Lifecycle']\n"
            "suite = unittest.TestSuite([case('test_two_serving_cases_hold_capacity_until_stop_and_reset_are_verified')])\n"
            "assert unittest.TextTestRunner().run(suite).wasSuccessful()\n")
    def git(*args):
        return subprocess.check_output(["git",*args],cwd=repo,text=True).strip()
    git("init","-qb","main")
    git("add",".")
    git("-c","user.name=Ascin rehearsal","-c","user.email=rehearsal@localhost","commit","-qm","Retain historical reset baseline")
    base = git("rev-parse","HEAD")
    git("update-ref","refs/ascin/pins/"+base,base)
    remote = root/"rehearsal.git"
    subprocess.run(["git","init","--bare","-q",remote],check=True)
    git("push",str(remote),base+":refs/heads/main")
    return repo, base, remote


def process(stack, root, name, command, env):
    stream = stack.enter_context((root/(name+".log")).open("w"))
    child = subprocess.Popen(command,env=env,stdout=stream,stderr=stream)
    def stop():
        if child.poll() is None:
            child.terminate()
        child.wait(timeout=15)
    stack.callback(stop)
    return child


def evidence(root, issue):
    with closing(sqlite3.connect((root/"flow.sqlite").as_uri()+"?mode=ro",uri=True)) as db:
        records = {stage:json.loads(result) for stage,result in db.execute(
            "SELECT stage,result FROM steps WHERE issue=? AND result IS NOT NULL ORDER BY position",(issue,))}
    deploy, verify, accept = [records[stage] for stage in ("Deploy","Verify","Acceptor")]
    selected, observed = deploy["observed"], verify["observed"]
    assert observed["passed"] and accept["report"]["outcome"]=="passed"
    assert observed["installed_checks"]["batch_acceptance"]["plan"]["assertions"] == ASSERTIONS
    assert any(export["tool"]=="artifact.read.v1" and export["result"]["reference"]==observed["probe_result"]
               for export in accept["exports"])
    assert selected["fresh_target"] and selected["flow_runtime"]
    assert selected["installed_checks"]["issue"] == issue
    for field in ("commit","artifact_sha256","fresh_target","flow_runtime","disposable_vm","generation","target_hub"):
        assert selected[field] == observed[field], field
    reset = json.loads((root/"slots"/(selected["fresh_target"]+".release.json")).read_text())
    assert reset["released"] and reset["baseline"]=="empty" and reset["issue"]==issue
    assert reset["instance"] == selected["disposable_vm"]
    assert not (root/"vm-state"/selected["fresh_target"]).exists()
    return {"issue":issue,"deploy":deploy["id"],"verify":verify["id"],"acceptance":accept["report_id"],
            "probe":observed["probe_result"],"slot":reset["slot"],"commit":selected["commit"],
            "artifact_sha256":selected["artifact_sha256"],"flow_runtime":selected["flow_runtime"],
            "disposable_vm":selected["disposable_vm"], "batch_assertions_due":ASSERTIONS,"placement":records["Batcher"]["placement"]}


def run_combined(root, core, issue, timeout):
    profile = json.loads((root/"profile.json").read_text())
    delivery = Client(core.url,(root/"credentials/flow-native-delivery").read_text().strip())
    placement = delivery.call("GET","/production-eligibility/"+issue)["waiting"]["placement"]
    attempt = approve(core, CanonicalGit(root/"source",profile["canonical_remote"]),
                      placement["job"], profile["production"]["hub"])
    def terminal():
        batch = core.call("GET","/production-batches/"+attempt["id"])
        atomic_record(root/"batch-result.json",batch)
        if batch["stage"] in ("rejected","recovered"):
            raise RuntimeError(f"private batch {batch['stage']}: {batch['detail']}")
        return batch if batch["stage"]=="accepted" else None
    return wait(terminal,timeout)


def nested_receiver(stack, root, env, hub, hosts, repo, base, binary, vm_profile, backend):
    """Enroll real delivery targets and scoped credentials for the disposable child Flow."""
    keys = hosts["disposable"]/"flow"/"runtime"/"credentials"
    keys.mkdir(parents=True,mode=0o700)
    receiver = "rehearsal-nested-disposable"
    targets = {side:root/("child-"+side) for side in ("disposable","baseline")}
    for side,host in targets.items():
        service(env,stack,host,"child-"+side,base,binary,repo,vm_profile)
    route = repo/"flow"/"patch-maintenance.json"
    nested = root/"nested.json"
    atomic_record(nested,{"core":hub.url,"hub":hub.call("GET","/hub")["hub"],"host":str(hosts["disposable"]),
                          "credentials":str(keys),"state":str(hosts["disposable"]/"flow"/"scheduler.sqlite"),
                          "definition":str(route),"native_receiver":receiver,
                          "targets":{side:str(host) for side,host in targets.items()}},private=True)
    hub.call("PUT","/connectors/"+receiver+"/1",{"endpoint":"https://"+receiver+".invalid",
             "credential_ref":"nested_delivery","expected_site":receiver})
    token = credential(keys,receiver)
    hub.call("PUT","/receivers/"+receiver+"/credential",{"token_sha256":hashlib.sha256(token.encode()).hexdigest()})
    reconcile_profile(hub,keys,json.loads(route.read_text()),
                      {"native_receiver":receiver,"automatic_disposable":True})
    host = targets["disposable"]
    config = json.loads((host/"host.json").read_text())
    policy = root/"nested-disposable.json"
    child_slots = root/"nested-slots"
    child_slots.mkdir(mode=0o700)
    with closing(socket.socket()) as a, closing(socket.socket()) as b:
        for sock in (a,b):
            sock.bind(("127.0.0.1",0))
        ports = [sock.getsockname()[1] for sock in (a,b)]
    atomic_record(policy,{"host_id":config["host_id"],"hub_id":config["hub_id"],
                  "staging_root":str(root/"nested-staging"),"approval_key":str(host/"signer.pem"),
                  "fresh_pool":{"root":str(child_slots),"ports":ports,"approval_key":str(host/"signer.pem"),
                                backend:json.loads(vm_profile.read_text())}},private=True)
    scoped_env = {k:v for k,v in env.items() if not k.startswith("ASCIN_")}
    scoped_env.update(ASCIN_RECEIVER_TOKEN=token,ASCIN_NATIVE_CONTROL_TOKEN=hub.token)
    for role in ("builder","tester","deployer"):
        scoped_env["ASCIN_NATIVE_"+role.upper()+"_TOKEN"] = credential(keys,"flow-native-"+role)
    child = process(stack,root,"nested-delivery",[sys.executable,"-B",repo/"flow"/"native_receiver.py",
                    hub.url,receiver,root/"nested-delivery.sqlite",root/"nested-approvals",host,targets["baseline"],
                    "--disposable-policy",policy],scoped_env)
    client = Client(hub.url+"/receivers/"+receiver,token)
    def ready():
        if child.poll() is not None:
            raise RuntimeError("nested receiver exited during enrollment")
        return any(binding["healthy"] and binding["reported_site"]==receiver
                   for binding in client.call("GET","/connectors"))
    wait(ready,60)
    hub.call("PUT","/connectors/"+receiver+"/1/select",{"expected_serving":None})
    return nested


def run(args):
    os.umask(0o077)
    root = args.directory.resolve()
    root.mkdir(mode=0o700,exist_ok=True)
    if any(root.iterdir()) or root.stat().st_mode & 0o077:
        raise ValueError("case rehearsal needs an empty private directory")
    repo, base, remote = prepare(root, args.revision, args.regression)
    env = {key:value for key,value in os.environ.items() if not key.startswith("ASCIN_")}
    provider = root/"worker.sh"
    provider.write_text("#!/bin/sh\nexec env ASCIN_TEST_LEASED_CASE="+shlex.quote(str(root))+" "+
                        shlex.quote(str(PROJECT/"tests/flow_provider.py"))+' "$@"\n')
    provider.chmod(0o700)
    env.update(ASCIN_CODEX_BIN=str(provider),ASCIN_CODEX_HEADLESS_WORKERS="1",CARGO_NET_OFFLINE="true")
    hosts = {side:root/side for side in RECEIVERS}
    slots, vm_root = root/"slots", root/"vm-state"
    slots.mkdir()
    vm_root.mkdir()
    profile = {**json.loads(args.vm_profile.read_text()),"root":str(vm_root)}
    backend = "container" if getattr(args, "container", False) else "vm"
    vm_profile = root/"vm.json"
    atomic_record(vm_profile, profile)
    issue = "leased-vm-"+secrets.token_hex(8)
    with ExitStack() as stack:
        def clean_guests():
            for state in vm_root.glob("case-*/vm.json"):
                if backend == "container":
                    from disposable_container import Guest as ContainerGuest
                    ContainerGuest(profile, state.parent.name).destroy()
                else:
                    Guest(profile, state.parent.name).destroy()
        stack.callback(clean_guests)
        clients = {side:service(env,stack,host,side,base,args.binary.resolve(strict=True),repo,vm_profile)
                   for side,host in hosts.items()}
        identities = {side:client.call("GET","/hub")["hub"] for side,client in clients.items()}
        core = clients["production"]
        rehearsal = root/"profile.json"
        atomic_record(rehearsal,{"canonical_remote":str(remote),**{
            side:{"host":str(host),"hub":identities[side]} for side,host in hosts.items()}})
        env["ASCIN_BATCH_REHEARSAL_PROFILE"] = str(rehearsal)
        flow = PROJECT/"flow"
        service_list = []
        runtimes = {}
        if args.through_batch:
            nested = nested_receiver(stack,root,env,clients["disposable"],hosts,repo,base,
                                     args.binary.resolve(strict=True),vm_profile,backend)
            runtimes = {side:enroll_runtime(stack,root,host,side,clients[side],repo,base,rehearsal,nested)
                        for side,host in hosts.items()}
        else:
            service_list.append(process(stack, root, "flow", [sys.executable,flow/"ascin_flow.py",core.url,
                                "flow",root/"flow.sqlite",flow/"patch-maintenance.json",
                                "--automatic-disposable","--batch-delivery"],env))
        # Receivers read their effective capabilities when they start. Finish
        # enrollment (including the installed Flow verifier) first.
        if runtimes:
            runtimes["disposable"][1]()
        for side,host in hosts.items():
            identity = json.loads((host/"host.json").read_text())
            policy = root/(side+"-batch.json")
            atomic_record(policy,{"host_id":identity["host_id"],"hub_id":identity["hub_id"],
                                  "canonical_remote":str(remote),"signing_key":str(host/"signer.pem"),
                                  "allow_reviewed_migrations":True,
                                  **({"flow_runtime":runtimes[side][0]} if runtimes else {})})
            receiver = [sys.executable,flow/"native_receiver.py",core.url,RECEIVERS[side],root/(side+".sqlite"),
                        root/"approvals",hosts["disposable"],hosts["production"],"--batch-side",side,
                        "--batch-policy",policy,"--batch-ledger",root/"ledger"]
            if side == "disposable":
                with closing(socket.socket()) as a, closing(socket.socket()) as b:
                    for sock in (a,b):
                        sock.bind(("127.0.0.1",0))
                    ports = [sock.getsockname()[1] for sock in (a,b)]
                native = root/"disposable.json"
                atomic_record(native,{"host_id":identity["host_id"],"hub_id":identity["hub_id"],
                    "staging_root":str(root/"staging"),"approval_key":str(host/"signer.pem"),
                    "fresh_pool":{"root":str(slots),"ports":ports,"approval_key":str(host/"signer.pem"),backend:profile}})
                receiver.extend(["--disposable-policy",native])
            service_list.append(process(stack,root,side,receiver,env))
        if runtimes:
            runtimes["production"][1]()
        def healthy():
            if any(child.poll() is not None for child in service_list):
                raise RuntimeError("rehearsal service exited, see the retained logs")
            for name in RECEIVERS.values():
                peer = Client(core.url+"/receivers/"+name,(root/"credentials"/name).read_text().strip())
                if not any(conn["serving"] == 1 and conn["healthy"] for conn in peer.call("GET","/connectors")):
                    return False
            return True
        wait(healthy,60)
        core.call("PUT","/jobs/"+issue,{"job_type":"ascin.monitor.v1","receiver":"flow"})
        core.call("PUT","/invocations/"+issue,{"job":issue,"tool":"flow.start.v1","input":{"request":REQUEST}})
        def settled():
            if any(child.poll() is not None for child in service_list):
                raise RuntimeError("rehearsal service exited, see the retained logs")
            with closing(sqlite3.connect((root/"flow.sqlite").as_uri()+"?mode=ro",uri=True)) as db:
                row = db.execute("SELECT stage,state,detail FROM issues WHERE id=?",(issue,)).fetchone()
                # A scripted Coder has no new repair after Deployer inspects and
                # reports a failed suite. Preserve this exact failure before the
                # route can spend a second release run on the same patch.
                failure = db.execute("SELECT result FROM steps WHERE issue=? AND stage='Deployer' "
                                     "AND result IS NOT NULL ORDER BY position DESC LIMIT 1",(issue,)).fetchone()
                if failure:
                    result = json.loads(failure[0])
                    if result["report"]["outcome"]=="failed":
                        atomic_record(root/"failed-deployment-review.json",result)
                        raise RuntimeError(f"Deployer reported a failed deployment or verification; inspect {result['report_id']}")
                if row and row[1]=="blocked":
                    raise RuntimeError(f"fresh case blocked at {row[0]}: {row[2]}")
                return db.execute("SELECT 1 FROM steps WHERE issue=? AND stage='Batcher' AND result IS NOT NULL",
                                  (issue,)).fetchone()
        wait(settled,args.timeout)
        result = evidence(root,issue)
        atomic_record(root/"result.json",result)
        print(json.dumps(result,indent=2), flush=True)
        if args.through_batch:
            run_combined(root, core, issue, args.timeout)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vm_profile",type=Path)
    parser.add_argument("binary",type=Path)
    parser.add_argument("directory",type=Path)
    parser.add_argument("--revision",default="HEAD")
    parser.add_argument("--regression",type=Path)
    parser.add_argument("--container",action="store_true",help="install into a rootless Podman case target")
    parser.add_argument("--through-batch",action="store_true")
    parser.add_argument("--timeout",type=int,default=3600)
    run(parser.parse_args())
