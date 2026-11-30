"""Exercise the unfamiliar-tool lifecycle twice through authenticated HTTP."""
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from git_pin import PROJECT, hub
from provisioning import reject
from tool_revisions import wait, RECEIVER

TOOL = "document.lines.v1"
SOURCE = """import json, sys
from pathlib import Path
request = json.load(sys.stdin)
assert not Path('/home').exists() and not Path('/etc/passwd').exists()
sources=request.get('sources') or {}
print(json.dumps(len(request['artifacts']['document'].splitlines()) + sum(len(s.splitlines()) for s in sources.values())))
"""
def exercise(root, managed):
    repo, state = root / "repo", root / "state"
    repo.mkdir()
    def git(*args):
        return subprocess.check_output(["git","-C",repo,*args],text=True).strip()
    git("init","-qb","main")
    (repo/"README.md").write_text("repository\n")
    git("add",".")
    git("-c","user.name=test","-c","user.email=test@example.invalid","commit","-qm","base")
    private, public = root/"key",root/"public"
    subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True)
    subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",public],check=True)
    os.environ["ASCIN_TOOL_APPROVAL_KEY"]=str(public)
    provider=root/"codex"
    provider.write_text("#!"+sys.executable+"\n"+(PROJECT/"tests/fake_codex.py").read_text())
    provider.chmod(0o700)
    os.environ["ASCIN_CODEX_BIN"]=str(provider)

    def participant(admin, name,role):
        token=secrets.token_hex(32)
        admin("/participants/"+name,{"role":role,"receiver":RECEIVER,"token_sha256":hashlib.sha256(token.encode()).hexdigest()})
        def api(path,body=None):
            req=Request(admin.url+path,method="GET" if body is None else "PUT",
                        headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"},
                        data=None if body is None else json.dumps(body).encode())
            with urlopen(req,timeout=20) as response:
                return None if response.status==204 else json.load(response)
        return api

    def job(api,ident,kind,**kwargs):
        return api("/jobs/"+ident,{"receiver":RECEIVER,"job_type":kind,**kwargs})
    def invoke(api,ident,tool,job,inputs,expected="succeeded"):
        api("/invocations/"+ident,{"tool":tool,"job":job,"input":inputs})
        result=wait(api,ident)
        assert result["state"]==expected,result
        return result
    with hub(repo,state) as admin:
        author=participant(admin,"author","maintainer.v2")
        tester=participant(admin,"tester","tester.v1")
        stranger=participant(admin,"stranger","maintainer.v2")
        base=job(author,"change","ascin.development.v1")["source_commits"]["coordination-source"]
        job(stranger,"private","ascin.development.v1")
        reject(403,lambda:job(stranger,"change","ascin.development.v1"))
        reject(403,lambda:author("/invocations/unauthorized",{"job":"change","tool":"tool.activate.v1","input":{}}))
        patch="".join(difflib.unified_diff([],SOURCE.splitlines(True),fromfile="/dev/null",tofile="b/lines.py"))
        schema={"type":"object","properties":{"document":{"type":"object"}},"required":["document"],"additionalProperties":False}
        definition={"id":TOOL,"description":"Count lines in a handed-off UTF-8 artifact.","entry":"lines.py",
                    "input_schema":schema,"output_schema":{"type":"integer"},"artifact_field":"document"}
        steps=[["source.read.v1",{"path":"README.md"}],["source.apply.v1",{"base":base,"patch":patch}],
               ["tool.define.v1",definition],["tool.publish.v1",{"tool":TOOL,"candidate":"$1"}]]
        if managed:
            steps.insert(0,["job.open.v1",{"job":"managed-change"}])
            steps[-1][1]["candidate"]="$2"
            receipt=invoke(author,"author-session","agent.provision.v1","change",{"role":"maintainer.v2","instructions":json.dumps(steps)})
            children=author("/assignments/author-session")["calls"]
            candidate,revision=children[2],children[4]
            assert author("/jobs/managed-change")["source_commits"]["coordination-source"]==base
            assert author("/invocations/"+candidate)["job"]["id"]=="managed-change"
            for child in children: assert author("/invocations/"+child)["caller"]=="assignment:author-session"
        else:
            ids=[]
            for tool,inputs in steps:
                inputs={k:ids[1] if v=="$1" else v for k,v in inputs.items()}
                ident="external-"+str(len(ids))
                assert invoke(author,ident,tool,"change",inputs)["caller"]=="participant:author"
                ids.append(ident)
            candidate,revision=ids[1],ids[3]
        reject(403,lambda:stranger("/invocations/"+revision))
        reject(400 if managed else 403,lambda:stranger("/invocations/"+revision,{"job":"private","tool":"tool.publish.v1","input":{"candidate":candidate,"tool":TOOL}}))
        reject(403,lambda:job(tester,"check","ascin.testing.v1",candidate=candidate))
        for ref in [candidate,revision]:
            invoke(author,"share-"+ref[-25:],"receipt.share.v1","managed-change" if managed else "change",{"invocation":ref,"recipient":"tester"})
        job(tester,"check","ascin.testing.v1",candidate=candidate)
        inspected=invoke(tester,"inspected","receipt.inspect.v1","check",{"invocation":revision})
        assert inspected["result"]["id"]==revision
        text="one\ntwo\nthree"
        digest=hashlib.sha256(text.encode()).hexdigest()
        artifact=invoke(tester,"sample","artifact.put.v1","check",{"content":text,"sha256":digest})["result"]
        args={"document":artifact}
        admin("/tool-checks/"+TOOL,{"input":args,"expected":3})
        check=invoke(tester,"verified","tool.check.v1","check",{"revision":revision})
        assert check["result"]["verified"]==3
        job(admin,"owner","ascin.tool-release.v1")
        signed={"action":"tool.activate.v1","invocation":"select","receiver":RECEIVER,"tool":TOOL,"revision":revision,
                "commit":tester("/invocations/"+revision)["result"]["commit"],"expected_generation":0}
        body=root/"approval";body.write_text(json.dumps(signed,separators=(",",":"),sort_keys=True))
        sig=subprocess.check_output(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",body]).hex()
        invoke(admin,"select","tool.activate.v1","owner",{"revision":revision,"expected_generation":0,"signature":sig})
        admin("/consumer-roles/reader.v1",{"purpose":"Count document lines.","receiver":RECEIVER,"tool":TOOL})
        reader=participant(admin,"reader","reader.v1")
        assert reader("/tools")[0]["input_schema"]==schema
        job(reader,"read","use.reader.v1")
        failed=invoke(reader,"hidden",TOOL,"read",args,"failed")
        assert "authority" in failed["detail"]
        tester("/handoffs/sample/reader",{})
        reject(400,lambda:reader("/invocations/bad",{"job":"read","tool":TOOL,"input":{}}))
        ordinary=invoke(reader,"count",TOOL,"read",args)
        assert ordinary["result"]==3 and ordinary["implementation"]["revision"]==revision
        session=invoke(reader,"reader-session","agent.provision.v1","read",{"role":"reader.v1","instructions":json.dumps([[TOOL,args]])})
        child=reader("/invocations/"+session["result"]["invocation"])
        assert child["result"]==3 and child["caller"]=="assignment:reader-session"
        (state/"artifacts"/digest).write_bytes(b"X"*len(text))
        assert "digest mismatch" in invoke(reader,"corrupt",TOOL,"read",args,"failed")["detail"]
        (state/"artifacts"/digest).write_text(text)
        data=root/"rules";data.mkdir()
        subprocess.run(["git","-C",data,"init","-qb","main"],check=True)
        (data/"guide").write_text("first rule\nsecond rule\n")
        subprocess.run(["git","-C",data,"add","."],check=True)
        subprocess.run(["git","-C",data,"-c","user.name=Test","-c","user.email=t@example.invalid","commit","-qm","guide"],check=True)
        membership={"guide":{"repository":str(data),"branch":"refs/heads/main","operations":["read"]}}
        for _ in range(2): admin("/source-sets/guidance.v1",membership)
        step={"tool":"source.read.v1","receiver":RECEIVER,"job_type":"ascin.development.v1","input":{"path":"README.md"},
              "branch":{"pointer":"/content","equals":"repository\n","next":1}}
        diagnostic={"tool":TOOL,"receiver":RECEIVER,"job_type":"use.reader.v1","input":args,
                    "sources":{"doc":{"source_set":"ascin.build-sources.v3","role":"coordination-source","file":"README.md"},
                               "rules":{"source_set":"guidance.v1","role":"guide","file":"guide"}}}
        for mode,condition in [("matched","repository\n"),("unmatched","other")]:
            admin("/chains/"+mode,{"steps":[{**step,"branch":{**step["branch"],"equals":condition}},diagnostic]})
            run="/jobs/read/chains/"+mode
            reject(403,lambda:reader(run,{"chain":mode,"input":{}}))
            admin("/chains/"+mode+"/participants/reader",{})
            reader(run,{"chain":mode,"input":{}})
            for _ in range(150):
                result=reader("/chain-runs/"+mode)
                if result["state"] not in ("ready","waiting"):break
                time.sleep(.05)
            assert result["state"]=="succeeded",result
            if mode=="matched":
                assert result["outcome"]==6,result
                calls=reader("/resolve/invocations?job=read")
                details=[reader("/resolve/causes/"+v["id"]) for v in calls if v["id"].startswith("step-")]
                last=next(v for v in details if v["step"]["step"]==1)
                assert last["parent"] and set(last["step"]["sources"])=={"doc","rules"}
            else:assert result["outcome"]["content"]=="repository\n"
        # Pool workers use the same contract, source pin and artifact grant.
        sys.path.insert(0,str(PROJECT/"examples"))
        from receiver import request
        import python_worker
        from concurrent.futures import ThreadPoolExecutor
        pool={}
        for worker in ("east","west"):
            token=secrets.token_hex(32)
            admin("/workers/"+worker,{"receiver":RECEIVER,"tool":TOOL,"slots":1,"token_sha256":hashlib.sha256(token.encode()).hexdigest()})
            base=admin.url+"/workers/"+worker
            request(base,token,"PUT","/presence",{"revisions":[revision]})
            pool[worker]=(base,token)
        for ident in ("pool-one","pool-two"):
            reader("/invocations/"+ident,{"job":"read","tool":TOOL,"input":args})
        with ThreadPoolExecutor(2) as ex:
            futures=[ex.submit(request,url,key,"PUT","/claims/first") for url,key in pool.values()]
            claims=[f.result() for f in futures]
        assert {c["invocation"] for c in claims}=={"pool-one","pool-two"}
        for (url,key),c in zip(pool.values(),claims,strict=True):
            assert c["revision"]==revision and c["request"]["artifacts"]["document"]==text
            assert request(url,key,"PUT","/claims/first")==c
            request(url,key,"PUT","/outcomes/first",{"result":3})
            request(url,key,"PUT","/outcomes/first",{"result":3})
        reader("/invocations/worker-code",{"job":"read","tool":TOOL,"input":args})
        url,key=pool["east"]
        python_worker.cycle(url,key,root/"slot",[revision])
        assert reader("/invocations/worker-code")["result"]==3
        key=secrets.token_hex(32)
        policy={"tool":TOOL,"policy":{"lease_ms":12000,"session_sha256":hashlib.sha256(key.encode()).hexdigest()}}
        reader("/invocations/disconnect",{"job":"read","tool":"agent.provision.v1","child_wait":policy,
               "input":{"role":"reader.v1","instructions":"disconnect:"+json.dumps([TOOL,args])}})
        assert wait(reader,"disconnect")["state"]=="failed"
        child,=reader("/assignments/disconnect")["calls"]
        assert reader("/jobs/read/waits/"+child)["state"]=="held"
        python_worker.cycle(url,pool["east"][1],root/"slot",[revision])
        resumed=reader("/jobs/read/waits/"+child+"/resume",{"key":key})
        assert resumed["state"]=="resumed" and resumed["receipt"]["result"]==3
        print(("managed" if managed else "direct")+" author, independent check, signed selection and managed consumer passed",flush=True)


if __name__=="__main__":
    scratch=PROJECT/".ascin"/"scratch";scratch.mkdir(parents=True,exist_ok=True)
    for managed in (False,True):
        with tempfile.TemporaryDirectory(dir=scratch,prefix="capability-") as tmp:
            exercise(Path(tmp),managed)
