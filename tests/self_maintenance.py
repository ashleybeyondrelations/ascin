"""Run two managed maintenance cycles against a disposable, enrolled Linux user service."""
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import Request,urlopen

from git_pin import PROJECT,HUB
sys.path.insert(0,str(PROJECT/"src"))
from host_journal import durable_json
from host_launcher import Launcher,manifest_checksum

CASE={"before":"one\ntwo\n","patch":"--- a/document.txt\r\n+++ b/document.txt\r\n@@ -1,2 +1,2 @@\r\n one\r\n-two\r\n+three\r\n","expected":"one\nthree\n"}


def run(root):
    repo=root/"repo";repo.mkdir();host=root/"host";dataset=host/"datasets/current";dataset.mkdir(parents=True)
    files=subprocess.check_output(["git","ls-files","-co","--exclude-standard","-z"],cwd=PROJECT).split(b"\0")
    for raw in filter(None,files):
        path=Path(os.fsdecode(raw));target=repo/path;target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(PROJECT/path,target)
    def git(*args):return subprocess.check_output(["git","-C",repo,*args],text=True).strip()
    git("init","-qb","main");git("add",".");git("-c","user.name=Fixture","-c","user.email=test@example.invalid","commit","-qm","initial ascin source")
    initial=git("rev-parse","HEAD")
    for name in ("launcher","bootstrap","approvals","releases","artifacts"): (host/name).mkdir()
    for name in ("host_journal.py","host_launcher.py","rollout_host.py","release_check.py","migration_snapshot.py"):
        shutil.copy2(PROJECT/"src"/name,host/"launcher"/name)
    for name in ("src/host_journal.py","src/launcher_bundle.py","host/launcher_bootstrap.py"):
        shutil.copy2(PROJECT/name,host/"bootstrap")
    with socket.socket() as sock:sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
    unit=subprocess.check_output(["systemd-escape","--path","--template=ascin-hub@.service",host],text=True).strip()
    bootstrap=secrets.token_hex(32);(host/"service.token").write_text(bootstrap)
    private=root/"owner.pem"
    subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True)
    subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",host/"approval.pub"],check=True)
    fake=root/"codex";fake.write_text("#!"+sys.executable+"\n"+(PROJECT/"tests/fake_codex.py").read_text());fake.chmod(0o700)
    env=dict(os.environ,ASCIN_TOKEN=bootstrap,ASCIN_PORT=str(port),ASCIN_HOST_ROOT=str(host),ASCIN_CODEX_BIN=str(fake))
    keys=["PATH","CARGO_HOME","RUSTUP_HOME","LD_LIBRARY_PATH","TMPDIR","ASCIN_CODEX_BIN"]
    config=host/unit
    config.write_text((PROJECT/"host/ascin-hub@.service").read_text()+"".join(f'Environment="{k}={env[k]}"\n' for k in keys if k in env))
    durable_json(host/"host.json",{"host_id":"fixture","hub_id":"test-hub","repository":str(repo),"unit":unit,"port":port})
    durable_json(dataset/"dataset.json",{"hub_id":"test-hub","dataset_id":"current"})
    subprocess.run(["systemctl","--user","link","--runtime",config],check=True)
    url=f"http://127.0.0.1:{port}"
    def client(token):
        def api(path,body=None):
            req=Request(url+path,method="GET" if body is None else "PUT",headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"},data=None if body is None else json.dumps(body).encode())
            with urlopen(req,timeout=20) as r:return None if r.status==204 else json.load(r)
        return api
    admin=client(bootstrap)
    proc=subprocess.Popen([HUB,repo,dataset],stdout=subprocess.PIPE,env=env,text=True)
    try:
        assert proc.stdout.readline().strip()==url
        people={}
        for who,role in [("author","maintainer.v1"),("builder","builder.v1"),("tester","release-tester.v1"),("deployer","deployer.v1")]:
            key=secrets.token_hex(32)
            admin("/participants/"+who,{"receiver":"ascin.coordination","role":role,"token_sha256":hashlib.sha256(key.encode()).hexdigest()})
            people[who]=client(key)
        def job(who,id,candidate=None):
            api=people[who];settings=api("/registry")["agent_roles"][0]
            return api("/jobs/"+id,{"receiver":"ascin.coordination","job_type":settings["job_type"],"candidate":candidate})
        def finished(api,id,expected="succeeded"):
            end=time.monotonic()+1200
            while time.monotonic()<end:
                try:r=api("/invocations/"+id)
                except (URLError,ConnectionError,TimeoutError):time.sleep(.25);continue
                if r["state"] not in ("queued","running","waiting","handoff"):
                    if r["state"]!=expected:
                        print(json.dumps(r),flush=True)
                        if r["tool"]=="agent.provision.v1":
                            for child in api("/assignments/"+id)["calls"]:print(json.dumps(api("/invocations/"+child)),flush=True)
                    assert r["state"]==expected,r
                    return r
                time.sleep(.2)
            raise TimeoutError(id)
        def call(who,id,job_id,tool,inputs,expected="succeeded"):
            api=people[who];api("/invocations/"+id,{"tool":tool,"job":job_id,"input":inputs})
            return finished(api,id,expected)
        def session(who,id,j,steps):
            role=people[who]("/registry")["agent_roles"][0]["id"]
            receipt=call(who,id,j,"agent.provision.v1",{"role":role,"instructions":json.dumps(steps)})
            return receipt["result"].get("candidate") or receipt["result"]["invocation"]
        def share(who,ref,dest):
            people[who]("/handoffs/"+ref+"/"+dest,{})
        def approve(ident,release,stage,generation):
            d={"version":1,"action":"activate","transaction_id":ident,"host_id":"fixture","hub_id":"test-hub","expected_generation":generation,
               "release_id":release,"manifest_sha256":stage["manifest_sha256"],"release_evidence_sha256":stage["release_evidence_sha256"],"dataset_id":"current"}
            if generation:d["drain_seconds"]=30
            doc=root/(ident+".json");sig=root/(ident+".sig");durable_json(doc,d)
            subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",doc,"-out",sig],check=True)
            return doc,sig
        previous=None;candidate=None;serving_commit=initial
        for generation in range(3):
            suffix=str(generation);b,t,d="build-"+suffix,"test-"+suffix,"deploy-"+suffix
            if generation:
                a="edit-"+suffix;change=job("author",a);base=change["source_commits"]["coordination-source"]
                assert base==serving_commit
                path="src/authoring.rs" if generation==1 else "README.md"
                original=call("author","read-"+suffix,a,"source.read.v1",{"path":path})["result"]["content"]
                if generation==1:
                    start=original.index("    fs::write(tree.join(patchfile), change.patch)?;")
                    end=original.index("    let diff =",start)
                    replacement='    fs::write(tree.join(patchfile), &change.patch)?;\n    let args = ["apply", "--cached", "--whitespace=nowarn", patchfile];\n    if let Err(error) = git::run(tree, &args) {\n        if !change.patch.contains("\\r\\n") { return Err(error); }\n        fs::write(tree.join(patchfile), change.patch.replace("\\r\\n", "\\n"))?;\n        git::run(tree, &args)?;\n    }\n'
                    updated=original[:start]+replacement+original[end:]
                else:updated=original+"\nApply accepts unified patches transported with CRLF line endings.\n"
                patch="".join(difflib.unified_diff(original.splitlines(True),updated.splitlines(True),fromfile="a/"+path,tofile="b/"+path))
                if generation==2:patch=patch.replace("\n","\r\n")
                candidate=session("author","author-"+suffix,a,[["source.apply.v1",{"base":base,"patch":patch}]])
                serving_commit=people["author"]("/invocations/"+candidate)["result"]["commit"]
                for dest in ["builder","tester"]:share("author",candidate,dest)
            job("builder",b,candidate);job("tester",t,candidate);job("deployer",d)
            schema=admin("/hub")["schema_version"]
            spec={"check":"$0","build":"$1","target":"linux-x86_64","schema_version":schema,"previous_release":previous,"compatible_from_schemas":[schema] if previous else []}
            print("Building generation",generation,"from",serving_commit,flush=True)
            release=session("builder","builder-"+suffix,b,[["coordination.check.v1",{}],["coordination.build.v1",{}],["release.publish.v1",spec]])
            for dest in ["tester","deployer"]:share("builder",release,dest)
            call("tester","smoke-"+suffix,t,"release.validate.v1",{"release_id":release})
            if generation:
                call("tester","rehearse-"+suffix,t,"migration.rehearse.v1",{"release_id":release})
                session("tester","tester-"+suffix,t,[["release.check-edit.v1",{"release_id":release,**CASE}]])
            else:
                call("tester","baseline-regression",t,"release.check-edit.v1",{"release_id":release,**CASE},"failed")
            staged=call("deployer","stage-"+suffix,d,"release.stage.v1",{"publication":release})["result"]
            tx="activation-"+suffix;doc,sig=approve(tx,release,staged,generation)
            if generation==0:
                proc.terminate();proc.wait(10)
                Launcher(host).submit(doc,sig)
            else:
                session("deployer","handoff-"+suffix,d,[["release.deliver.v1",{"document":doc.read_text(),"signature":sig.read_bytes().hex()}]])
                finished(admin,tx)
            assert admin("/hub")["release"]==release
            assert git("rev-parse","refs/heads/main")==initial
            print("Confirmed generation",generation+1,"release",release,flush=True)
            previous=release
        assert job("author","fresh")["source_commits"]["coordination-source"]==serving_commit
    finally:
        if proc.poll() is None:proc.terminate();proc.wait(10)
        subprocess.run(["systemctl","--user","stop",unit],check=False)
        subprocess.run(["systemctl","--user","disable","--runtime",unit],check=False,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)


if __name__=="__main__":
    scratch=PROJECT/".ascin/scratch";scratch.mkdir(parents=True,exist_ok=True)
    root=Path(tempfile.mkdtemp(prefix="self-maintenance-",dir=scratch))
    print("Disposable installation",root,flush=True)
    run(root)
    shutil.rmtree(root)
