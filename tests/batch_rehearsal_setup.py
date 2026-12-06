"""Exercise automatic rehearsal provisioning with two isolated Core processes."""
from contextlib import ExitStack, closing, contextmanager
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

from git_pin import HUB, PROJECT

sys.path.insert(0, str(PROJECT/"flow"))
from ascin_flow import Client
from rehearsal_setup import RECEIVERS, Rehearsal
from runtime_install import ENROLLMENT_CATALOGS, atomic_record, package


@contextmanager
def process(command, env):
    with subprocess.Popen(command, env=env,stdout=subprocess.PIPE,text=True) as child:
        try:
            yield child
        finally:
            child.terminate()
            child.wait(timeout=10)


def start_core(stack, repo, host, env):
    host.mkdir()
    token = secrets.token_hex(32)
    credential = host/"service.token"
    credential.write_text(token)
    credential.chmod(0o600)
    child = stack.enter_context(process([HUB,repo,host/"db"],
        dict(env, ASCIN_TOKEN=token, ASCIN_PORT="0", ASCIN_HOST_ROOT=str(host))))
    client = Client(child.stdout.readline().strip(), token)
    atomic_record(host/"host.json", {"host_id":host.name,"hub_id":host.name,"repository":str(repo),
                                    "port":int(client.url.rsplit(":",1)[1])})
    select(host, 1)
    key = host/"signer.pem"
    subprocess.run(["openssl","genpkey","-algorithm","Ed25519","-out",key],check=True)
    with (host/"approval.pub").open("wb") as public:
        subprocess.run(["openssl","pkey","-in",key,"-pubout"],stdout=public,check=True)
    return client


def select(host, generation):
    atomic_record(host/"journal.json", {"hub_id":host.name,"pending":None,"selected":{
        "release_id":f"release-{generation}","generation":generation,"dataset_id":"test-db"}})


def wait_for(test, workers):
    limit = time.monotonic()+30
    while time.monotonic() < limit:
        if any(worker.poll() is not None for worker in workers):
            raise AssertionError("a rehearsal service exited during provisioning")
        try:
            if test():
                return
        except (FileNotFoundError, HTTPError):
            pass
        time.sleep(.2)
    raise AssertionError("rehearsal provisioning did not become ready")


def exercise(root):
    repo, bare = root/"source", root/"rehearsal.git"
    subprocess.run(["git","init","-qb","main",repo],check=True)
    shutil.copytree(PROJECT/"flow",repo/"flow",ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(PROJECT/"utilities", repo/"utilities", ignore=shutil.ignore_patterns("__pycache__"))
    (repo/"examples").mkdir()
    for path in ENROLLMENT_CATALOGS:
        shutil.copyfile(PROJECT/path,repo/path)
    subprocess.run(["git","-C",repo,"add","flow","examples","utilities"],check=True)
    subprocess.run(["git","-C",repo,"-c","user.name=Fixture","-c","user.email=fixture@example.invalid",
                    "commit","-qm","fixture"],check=True)
    commit = subprocess.check_output(["git","-C",repo,"rev-parse","HEAD"],text=True).strip()
    components = root/"components"
    runtime = components/package(repo,commit,components)["sha256"]
    subprocess.run(["git","init","--bare","-q",bare],check=True)
    env = {key:value for key,value in os.environ.items() if not key.startswith("ASCIN_")}
    hosts = {side: root/side for side in RECEIVERS}
    with ExitStack() as stack:
        clients = {side:start_core(stack, repo, host, env) for side,host in hosts.items()}
        admin = clients["production"]
        profile = root/"setup.json"
        setup = {side:{"host":str(host),"hub":clients[side].call("GET", "/hub")["hub"]}
                 for side,host in hosts.items()}
        atomic_record(profile,{**setup,"canonical_remote":"rehearsal.git"})
        profile.chmod(0o600)
        env["ASCIN_BATCH_REHEARSAL_PROFILE"] = str(profile)
        flow = stack.enter_context(process([sys.executable,runtime/"ascin_flow.py",admin.url,"flow",
            root/"flow.sqlite",runtime/"patch-maintenance.json","--automatic-disposable","--batch-delivery"],env))
        keys = root/"credentials"

        def binding(side):
            name = RECEIVERS[side]
            receiver = Client(admin.url+"/receivers/"+name,(keys/name).read_text().strip())
            return receiver.call("GET", "/connectors")[0]

        wait_for(lambda: all(binding(side)["serving"] is None for side in RECEIVERS), [flow])
        workers = [flow]
        for side, host in hosts.items():
            policy = root/(side+".json")
            atomic_record(policy,{"host_id":host.name,"hub_id":host.name,"canonical_remote":str(bare),
                                  "signing_key":str(host/"signer.pem")})
            workers.append(stack.enter_context(process([sys.executable,runtime/"native_receiver.py",admin.url,
                RECEIVERS[side],root/(side+".sqlite"),root/"approvals",hosts["disposable"],hosts["production"],
                "--batch-side",side,"--batch-policy",policy,"--batch-ledger",root/"ledger"],env)))
        wait_for(lambda: all(binding(side)["serving"] == 1 and binding(side)["healthy"]
                             for side in RECEIVERS),workers)
        admin.call("PUT","/jobs/rehearsal-status",{"job_type":"ascin.monitor.v1","receiver":"flow"})
        status = "/invocations/rehearsal-flow-ready"
        admin.call("PUT",status,{"job":"rehearsal-status","tool":"flow.status.v1",
                                 "input":{"issue":"no-such-fixture"}})
        wait_for(lambda: admin.call("GET",status)["state"] == "failed",workers)
        assert admin.call("GET",status)["detail"] == "issue outside caller job"
        assert admin.call("GET","/jobs/flow-deployment")["receiver"] == RECEIVERS["disposable"]
        assert admin.call("GET","/jobs/flow-production-batch-deployment")["receiver"] == RECEIVERS["production"]
        assert admin.call("GET","/jobs/flow-registration")
        keys_before = {path.name:path.read_bytes() for path in keys.iterdir()}
        fingerprints = {side:client.call("GET","/hub")["tool_approval_sha256"] for side,client in clients.items()}
        assert len(set(fingerprints.values())) == 2
        # Simulate a selected dataset missing one of the expected registrations.
        with closing(sqlite3.connect(hosts["production"]/"db"/"coordination.sqlite")) as db, db:
            db.execute("DELETE FROM grants WHERE id='flow-native-observe'")
        def observe_grant():
            return any(grant["id"] == "flow-native-observe" and grant["revoked_by"] is None
                       for grant in admin.call("GET","/grants"))
        assert not observe_grant()
        select(hosts["production"],2)
        select(hosts["disposable"],2)
        wait_for(observe_grant,workers)
        assert keys_before == {path.name:path.read_bytes() for path in keys.iterdir()}
        for side, client in clients.items():
            assert client.call("GET","/hub")["tool_approval_sha256"] == fingerprints[side]
        try:
            Rehearsal(profile,clients["disposable"].url)
        except ValueError:
            pass
        else:
            raise AssertionError("rehearsal profile accepted a different coordinator")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        exercise(Path(folder))
    print("Isolated Flow reconciled signing trust and both receiver bindings across a revision change.")
