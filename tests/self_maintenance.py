"""Run two managed maintenance cycles against a disposable, enrolled Linux user service."""
from concurrent.futures import ThreadPoolExecutor
import argparse
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import Request,urlopen

from git_pin import PROJECT,HUB
sys.path.insert(0,str(PROJECT/"src"))
from host_journal import durable_json
from launcher_bundle import component_source
from host_launcher import Launcher,manifest_checksum

CASE={"before":"one\ntwo\n","patch":"--- a/document.txt\r\n+++ b/document.txt\r\n@@ -1,2 +1,2 @@\r\n one\r\n-two\r\n+three\r\n","expected":"one\nthree\n"}


def wait_until(predicate, timeout=90):
    end = time.monotonic()+timeout
    while time.monotonic()<end:
        if predicate():
            return
        time.sleep(.05)
    raise TimeoutError("timed out waiting for the cutover fixture")


def install_timing_hooks(root):
    """Pause real executables only inside this disposable service to make the queue boundary reproducible."""
    import shlex
    directory=root/"timing"
    directory.mkdir()
    for tool,condition,label in (
        ("openssl",'[ -f "$d/armed" ] && [ "$1" = pkeyutl ] && [ "$2" = -verify ] && case "$*" in */checks/*/document*) true;; *) false;; esac',"delivery"),
        ("git",'[ -f "$d/armed" ] && [ "${PWD##*/}" = call-queue-window ]',"read"),
    ):
        wrapper=directory/tool
        wrapper.write_text(f"""#!/bin/sh
d={shlex.quote(str(directory))}
if {condition}; then
    touch "$d/{label}-entered"
    timeout 90 sh -c 'while [ ! -f "$1" ]; do sleep .05; done' sh "$d/{label}-continue" || exit 1
fi
exec {shlex.quote(shutil.which(tool))} "$@"
""")
        wrapper.chmod(0o700)
    return directory


def run(root, live=False):
    repo=root/"repo";repo.mkdir();host=root/"host";dataset=host/"datasets/current";dataset.mkdir(parents=True)
    files=subprocess.check_output(["git","ls-files","-co","--exclude-standard","-z"],cwd=PROJECT).split(b"\0")
    for raw in filter(None,files):
        path=Path(os.fsdecode(raw))
        if live and path == Path("tests/self_maintenance.py"):
            # The driver contains the scripted answer and stays on the fixture host.
            continue
        target=repo/path;target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(PROJECT/path,target)
    def git(*args):return subprocess.check_output(["git","-C",repo,*args],text=True).strip()
    git("init","-qb","main");git("add",".");git("-c","user.name=Fixture","-c","user.email=test@example.invalid","commit","-qm","initial ascin source")
    initial=git("rev-parse","HEAD")
    for name in ("launcher","bootstrap","approvals","releases","artifacts"): (host/name).mkdir()
    for name in ("host_journal.py","host_launcher.py","rollout_host.py","release_check.py","migration_snapshot.py"):
        shutil.copy2(component_source(PROJECT/"src", name),host/"launcher"/name)
    for name in ("src/host_journal.py","src/launcher_bundle.py","host/launcher_bootstrap.py"):
        shutil.copy2(PROJECT/name,host/"bootstrap")
    with socket.socket() as sock:sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
    unit=subprocess.check_output(["systemd-escape","--path","--template=ascin-hub@.service",host],text=True).strip()
    bootstrap=secrets.token_hex(32);(host/"service.token").write_text(bootstrap)
    private=root/"owner.pem"
    subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True)
    subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",host/"approval.pub"],check=True)
    if live:
        provider = shutil.which(os.environ.get("ASCIN_CODEX_BIN", "codex"))
        if not provider:
            raise RuntimeError("Live acceptance requires the host's signed-in Codex executable")
    else:
        provider=root/"codex"
        provider.write_text("#!"+sys.executable+"\n"+(PROJECT/"tests/fake_codex.py").read_text())
        provider.chmod(0o700)
    env=dict(os.environ,ASCIN_TOKEN=bootstrap,ASCIN_PORT=str(port),ASCIN_HOST_ROOT=str(host),ASCIN_CODEX_BIN=str(provider))
    timing=install_timing_hooks(root)
    env["PATH"]=str(timing)+os.pathsep+env["PATH"]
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
    trace=[]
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
            instructions = steps if isinstance(steps,str) else json.dumps(steps)
            if live and isinstance(steps,list):
                instructions = ("Execute these registered tool calls in order. Replace each $N with the invocation ID "
                                "returned by zero-based step N. Wait for successful receipts.\n"+instructions)
            receipt=call(who,id,j,"agent.provision.v1",{"role":role,"instructions":instructions})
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
        regression = CASE
        previous=None;candidate=None;serving_commit=initial
        for generation in range(3):
            suffix=str(generation);b,t,d="build-"+suffix,"test-"+suffix,"deploy-"+suffix
            if generation:
                a="edit-"+suffix;change=job("author",a);base=change["source_commits"]["coordination-source"]
                assert base==serving_commit
                if live:
                    if generation == 1:
                        task = ("A valid unified diff transported with CRLF line endings is rejected by Apply. "
                                "Inspect the pinned sources and fix that behavior, preserving the exact expected file bytes. "
                                "Author a regression for document.txt in tests/apply-regression.json, with string fields "
                                "before, patch and expected for release.check-edit.v1. Submit the code and regression together "
                                "in one source proposal via the registered Apply tool. Use LF for that outer proposal.")
                    else:
                        task = ("Update README.md to document the supported line endings for unified patches. "
                                "Use the registered Apply tool and submit the unified diff itself with CRLF at every line boundary.")
                    candidate=session("author","author-"+suffix,a,task)
                else:
                    path="src/authoring.rs" if generation==1 else "README.md"
                    original=call("author","read-"+suffix,a,"source.read.v1",{"path":path})["result"]["content"]
                    if generation==1:
                        start=original.index("    fs::write(tree.join(patchfile), change.patch)?;")
                        end=original.index("    let diff =",start)
                        replacement='    fs::write(tree.join(patchfile), &change.patch)?;\n    let args = ["apply", "--cached", "--whitespace=nowarn", patchfile];\n    if let Err(error) = git::run(tree, &args) {\n        if !change.patch.contains("\\r\\n") { return Err(error); }\n        fs::write(tree.join(patchfile), change.patch.replace("\\r\\n", "\\n"))?;\n        git::run(tree, &args)?;\n    }\n'
                        updated=original[:start]+replacement+original[end:]
                    else:updated=original+"\nApply accepts unified patches transported with CRLF line endings.\n"
                    patch="".join(difflib.unified_diff(original.splitlines(True),updated.splitlines(True),fromfile="a/"+path,tofile="b/"+path))
                    if generation==1:
                        fixture=json.dumps(CASE,indent=2)+"\n"
                        patch+="".join(difflib.unified_diff([],fixture.splitlines(True),fromfile="/dev/null",
                                                           tofile="b/tests/apply-regression.json"))
                    else:
                        patch=patch.replace("\n","\r\n")
                    candidate=session("author","author-"+suffix,a,[["source.apply.v1",{"base":base,"patch":patch}]])
                serving_commit=people["author"]("/invocations/"+candidate)["result"]["commit"]
                if generation==2:
                    fresh=people["author"]("/invocations/"+candidate)
                    assert fresh["executable_sha256"]==admin("/releases/"+previous)["manifest"]["artifact_sha256"]
                for dest in ["builder","tester"]:share("author",candidate,dest)
                # Inspect the submitted transport bytes in the disposable fixture's receipt store.
                with sqlite3.connect((dataset/"coordination.sqlite").as_uri()+"?mode=ro",uri=True) as evidence:
                    payload, = evidence.execute("SELECT input FROM calls WHERE id=? AND state='succeeded'",[candidate]).fetchone()
                submitted = json.loads(payload)["patch"]
                if generation == 2:
                    assert "\r\n" in submitted and "\n" not in submitted.replace("\r\n",""), "fresh edit did not exercise CRLF"
                else:
                    review = "authored-regression"
                    job("author",review,candidate)
                    fixture = call("author","read-regression",review,"source.read.v1",{"path":"tests/apply-regression.json"})
                    regression=json.loads(fixture["result"]["content"])
                    assert set(regression)=={"before","patch","expected"} and regression["before"]!=regression["expected"]
                    assert "\r\n" in regression["patch"]

            job("builder",b,candidate);job("tester",t,candidate);job("deployer",d)
            schema=admin("/hub")["schema_version"]
            spec={"check":"$0","build":"$1","target":"linux-x86_64","schema_version":schema,"previous_release":previous,"compatible_from_schemas":[schema] if previous else []}
            print("Building generation",generation,"from",serving_commit,flush=True)
            release=session("builder","builder-"+suffix,b,[["coordination.check.v1",{}],["coordination.build.v1",{}],["release.publish.v1",spec]])
            for dest in ["tester","deployer"]:share("builder",release,dest)
            call("tester","smoke-"+suffix,t,"release.validate.v1",{"release_id":release})
            if generation:
                call("tester","rehearse-"+suffix,t,"migration.rehearse.v1",{"release_id":release})
                if generation == 1:
                    call("tester","authored-case-on-old",t,"release.check-edit.v1",{"release_id":previous,**regression},"failed")
                tested=session("tester","tester-"+suffix,t,[["release.check-edit.v1",{"release_id":release,**regression}]])
                checked=people["tester"]("/invocations/"+tested)
                assert checked["result"]["release"]==release and checked["result"]["outcome"]["bytes"]==len(regression["expected"].encode())

            else:
                call("tester","baseline-regression",t,"release.check-edit.v1",{"release_id":release,**CASE},"failed")
            staged=call("deployer","stage-"+suffix,d,"release.stage.v1",{"publication":release})["result"]
            tx="activation-"+suffix;doc,sig=approve(tx,release,staged,generation)
            if generation==0:
                proc.terminate();proc.wait(10)
                Launcher(host).submit(doc,sig)
            else:
                steps=[["release.deliver.v1",{"document":doc.read_text(),"signature":sig.read_bytes().hex()}]]
                if generation == 1:
                    old_digest=admin("/releases/"+previous)["manifest"]["artifact_sha256"]
                    source=call("author","before-cutover",a,"source.read.v1",{"path":"README.md"})["result"]["content"]
                    patch="".join(difflib.unified_diff(source.splitlines(True),(source+"\nQueued edit.\n").splitlines(True),
                                                        fromfile="a/README.md",tofile="b/README.md"))
                    (timing/"armed").touch()
                    with ThreadPoolExecutor(1) as pool:
                        handoff=pool.submit(session,"deployer","handoff-"+suffix,d,steps)
                        try:
                            wait_until(lambda:(timing/"delivery-entered").exists() or handoff.done(),360)
                            if handoff.done(): handoff.result()
                            assert (timing/"delivery-entered").exists()
                            author=people["author"]
                            author("/invocations/queue-window",{"tool":"source.read.v1","job":a,"input":{}})
                            queued=author("/invocations/queued-edit",{"tool":"source.apply.v1","job":a,
                                             "input":{"base":base,"patch":patch}})
                            assert queued["state"]=="queued" and queued["executable_sha256"]==old_digest
                            (timing/"delivery-continue").touch()
                            with sqlite3.connect((dataset/"coordination.sqlite").as_uri()+"?mode=ro",uri=True) as db:
                                wait_until(lambda:db.execute("SELECT 1 FROM rollout_gate WHERE invocation=?",[tx]).fetchone())
                                assert db.execute("SELECT state FROM calls WHERE id='queued-edit'").fetchone()==("queued",)
                        finally:
                            (timing/"delivery-continue").touch()
                            (timing/"read-continue").touch()
                            (timing/"armed").unlink(missing_ok=True)
                        handoff.result()
                    finished(admin,tx)
                    assert finished(author,"queued-edit")["executable_sha256"]==old_digest
                else:
                    session("deployer","handoff-"+suffix,d,steps)
                    finished(admin,tx)
            assert admin("/hub")["release"]==release
            entry={"generation":generation+1,"source":serving_commit,"candidate":candidate,"release":release,
                   "manifest":staged["manifest_sha256"],"activation":tx,"build_assignment":"builder-"+suffix}
            if generation:
                entry.update(author_session=people["author"]("/assignments/author-"+suffix)["session"],
                             tester_session=people["tester"]("/assignments/tester-"+suffix)["session"],check=tested)
            if generation==1:
                entry["queued_edit_digest"]=finished(people["author"],"queued-edit")["executable_sha256"]
            trace.append(entry)
            assert git("rev-parse","refs/heads/main")==initial
            print("Confirmed generation",generation+1,"release",release,flush=True)
            previous=release
        assert job("author","fresh")["source_commits"]["coordination-source"]==serving_commit
        if live:
            report=root.with_name(root.name+"-receipts.json")
            durable_json(report,{"provider":"live","generations":trace,"fresh_job_commit":serving_commit})
            print("Saved acceptance receipts",report,flush=True)
    finally:
        if proc.poll() is None:proc.terminate();proc.wait(10)
        subprocess.run(["systemctl","--user","stop",unit],check=False)
        subprocess.run(["systemctl","--user","disable","--runtime",unit],check=False,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("hub",nargs="?",help="built coordination executable")
    parser.add_argument("--live",action="store_true",help="use signed-in Codex and require a Maintainer-authored fix and regression")
    parser.add_argument("--with-remote-rollout",action="store_true",help="run the independent named-set receiver test concurrently")
    args=parser.parse_args()
    HUB=Path(args.hub).resolve() if args.hub else PROJECT/"target/debug/ascin"
    scratch=PROJECT/".ascin/scratch";scratch.mkdir(parents=True,exist_ok=True)
    root=Path(tempfile.mkdtemp(prefix="self-maintenance-",dir=scratch))
    print("Disposable installation",root,flush=True)
    with ThreadPoolExecutor(1) as pool:
        remote=pool.submit(subprocess.run,[sys.executable,"-B",PROJECT/"tests/compositions.py",HUB],check=True) if args.with_remote_rollout else None
        run(root,live=args.live)
        if remote:remote.result()
    shutil.rmtree(root)
