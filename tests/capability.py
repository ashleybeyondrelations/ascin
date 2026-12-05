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
def exercise(root, managed, live_restore=False):
    live_provider=os.environ.get("ASCIN_CODEX_BIN","codex")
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
        for kind,role in (("tool-check","tester.v1"),("consumer-role","maintainer.v2")):
            admin("/grant-managers/"+kind,{"participant":"stranger","role":role,"receiver":RECEIVER,
                "tool":"registry.register.v1","registration_kind":kind})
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
            assert author("/jobs/managed-change")["job_source_set"] == "job:managed-change"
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
        registration="registry.register.v1"
        check_input={"kind":"tool-check","id":TOOL,"definition":{"input":args,"expected":3}}
        grant={"recipient":"tester","tool":registration,"job":"check","input":check_input,"single_use":True}
        reject(403,lambda:stranger("/grants/too-broad",{**grant,"input":None}))
        reject(403,lambda:stranger("/grants/wrong-kind",{**grant,"input":{**check_input,"kind":"worker"}}))
        stranger("/grants/required-check",grant)
        reject(403,lambda:tester("/invocations/substitution",{"job":"check","tool":registration,
            "input":{**check_input,"definition":{"input":args,"expected":4}}}))
        profiles = json.loads((PROJECT/"examples/maintenance-profiles.json").read_text())
        mediator_profile = next(p for p in profiles if p["id"] == "astra-6.2-medium.v1")
        for profile in profiles:
            if profile != mediator_profile:
                invoke(admin, "profile-"+profile["id"].replace(".", "-"), registration, "check", profile)
        admin("/grants/register-profile", {**grant, "input": mediator_profile})
        conflict = {**mediator_profile, "definition": {**mediator_profile["definition"], "effort": "high"}}
        reject(403, lambda: tester("/invocations/ungranted-profile",
                                   {"job":"check","tool":registration,"input":conflict}))
        # A scoped role registration uses the same exact-definition grant as a tool check.
        def case_role(name, actions, completion, handoff):
            return {"kind": "scoped-role", "id": name.lower()+"-case.v1", "definition": {
                "name": name, "purpose": handoff, "handoff": handoff,
                "receiver": RECEIVER, "job_type": "ascin.case.v1", "source_set": "ascin.build-sources.v3",
                "profile": "sol-6.1-medium.v1", "actions": actions, "completion": completion}}
        tester_role = case_role("Tester", ["source.read.v1", "artifact.put.v1", "receipt.share.v1",
                                           "scratch.read.v1", "scratch.write.v1", "scratch.clear.v1"],
                                "receipt.share.v1", "Share the initial regression.")
        admin("/grants/register-tester", {**grant, "input": tester_role})
        if managed:
            steps=[[registration,check_input],[registration,mediator_profile],[registration,tester_role],["tool.check.v1",{"revision":revision}]]
            invoke(tester,"tester-session","agent.provision.v1","check",{"role":"tester.v1","instructions":json.dumps(steps)})
            registered,profile_call,role_call,verified=tester("/assignments/tester-session")["calls"]
            assert tester("/invocations/"+registered)["caller"]=="assignment:tester-session"
            assert tester("/invocations/"+profile_call)["caller"]=="assignment:tester-session"
            assert tester("/invocations/"+role_call)["caller"]=="assignment:tester-session"
            check=tester("/invocations/"+verified)
        else:
            invoke(tester,"register-check",registration,"check",check_input)
            invoke(tester,"register-profile",registration,"check",mediator_profile)
            invoke(tester,"register-case-tester",registration,"check",tester_role)
            check=invoke(tester,"verified","tool.check.v1","check",{"revision":revision})
        assert check["result"]["verified"]==3
        invoke(admin, "profile-replay", registration, "check", mediator_profile)
        invoke(admin, "profile-conflict", registration, "check", conflict, "failed")
        invoke(admin, "replay-role", registration, "check", tester_role)
        changed = {**tester_role, "definition": {**tester_role["definition"], "handoff": "Changed"}}
        invoke(admin, "conflicting-role", registration, "check", changed, "failed")
        # A rejected registration rolls back its role and actions. The same ID remains usable.
        for change in ({"actions": ["receipt.share.v1", "tool.publish.v1"]},
                       {"source_set": "ascin.build-sources.v1"}):
            invalid = {**tester_role, "id": "limited.v1", "definition": {**tester_role["definition"], **change}}
            invoke(admin, "invalid-"+next(iter(change)).replace("_","-"), registration, "check", invalid, "failed")
        invoke(admin, "register-limited", registration, "check", {**tester_role, "id": "limited.v1"})
        readers = []
        for name in ("Coder", "Reviewer"):
            role = case_role(name, ["source.read.v1", "artifact.read.v1", "artifact.put.v1"],
                             "artifact.read.v1", "Read the regression for the assigned case.")
            role["definition"]["profile"] = {"Coder":"sol-6.2-high.v1", "Reviewer":"terra-6.1-high.v1"}[name]
            ident = name.lower()
            invoke(admin, "register-"+ident, registration, "check", role)
            api = participant(admin, ident, role["id"])
            job(api, ident+"-job", "ascin.case.v1")
            readers.append((ident, api))
        origin = participant(admin, "baseline-author", tester_role["id"])
        baseline = job(origin, "baseline", "ascin.case.v1")
        sibling = job(origin, "sibling", "ascin.case.v1")
        assert baseline == job(origin, "baseline", "ascin.case.v1")
        assert baseline["source_set"] == sibling["source_set"]
        assert baseline["job_source_set"] != sibling["job_source_set"]
        for item in (baseline, sibling):
            invoke(origin, "draft-"+item["id"], "scratch.write.v1", item["id"],
                   {"name":"draft", "content":item["id"]})
        reject(403, lambda: readers[0][1]("/invocations/sibling-write",
               {"tool":"scratch.write.v1", "job":"sibling", "input":{"name":"draft","content":"another"}}))
        regression = "import sys\nassert sys.stdin.read().strip() == 'expected'\n"
        ref = invoke(origin, "regression", "artifact.put.v1", "baseline",
                     {"content": regression, "sha256": hashlib.sha256(regression.encode()).hexdigest()})["result"]
        cleared = invoke(origin, "discard-drafts", "scratch.clear.v1", "baseline", {})
        assert cleared["result"] == {"source_set":baseline["job_source_set"], "cleared":1}
        invoke(origin, "after-clear", "scratch.read.v1", "baseline", {"name":"draft"}, "failed")
        assert invoke(origin, "other-draft", "scratch.read.v1", "sibling",
                      {"name":"draft"})["result"]["content"] == "sibling"
        query = "/resolve/invocations?job_source_set="+baseline["job_source_set"]+"&tool=artifact.put.v1"
        row, = origin(query)
        assert row["id"] == ref["invocation"] and row["artifact_sha256"] == ref["sha256"]
        for ident, api in readers:
            assert api(query) == []
            invoke(api, "private-"+ident, "artifact.read.v1", ident+"-job", ref, "failed")
            handoff = {"invocation": "regression", "recipient": ident}
            if managed:
                invoke(origin, "share-session-"+ident, "agent.provision.v1", "baseline",
                       {"role": tester_role["id"], "instructions": json.dumps([["receipt.share.v1", handoff]])})
            else:
                invoke(origin, "share-regression-"+ident, "receipt.share.v1", "baseline", handoff)
            if managed:
                run = "read-session-"+ident
                invoke(api, run, "agent.provision.v1", ident+"-job",
                       {"role": ident+"-case.v1", "instructions": json.dumps([["artifact.read.v1", ref]])})
                assignment = api("/assignments/"+run)
                expected_model = {"coder":"gpt-6.2-sol", "reviewer":"gpt-6.1-terra"}[ident]
                assert assignment["settings"]["model"] == assignment["reported_model"] == expected_model
                assert assignment["settings"]["effort"] == assignment["reported_effort"] == "high"
                call, = assignment["calls"]
                read = api("/invocations/"+call)
            else:
                read = invoke(api, "read-"+ident, "artifact.read.v1", ident+"-job", ref)
            assert api(query) == [row]
            assert read["result"] == {"reference": ref, "content": regression}
            # Execute only the exact fixture program asserted above, using controlled inputs.
            for sample, expected_code in (("before", 1), ("expected", 0)):
                result = subprocess.run([sys.executable, "-I", "-c", read["result"]["content"]],
                                        input=sample, text=True, capture_output=True, timeout=5)
                assert result.returncode == expected_code, result
            reject(403, lambda: api("/invocations/publish-"+ident,
                   {"job": ident+"-job", "tool":"tool.publish.v1", "input":{}}))
        job(admin,"owner","ascin.tool-release.v1")
        signed={"action":"tool.activate.v1","invocation":"select","receiver":RECEIVER,"tool":TOOL,"revision":revision,
                "commit":tester("/invocations/"+revision)["result"]["commit"],"expected_generation":0}
        body=root/"approval";body.write_text(json.dumps(signed,separators=(",",":"),sort_keys=True))
        sig=subprocess.check_output(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",body]).hex()
        change="managed-change" if managed else "change"
        exposure={"kind":"consumer-role","id":"reader.v1","definition":{"purpose":"Count document lines.","receiver":RECEIVER,"tool":TOOL}}
        scope={"recipient":"author","tool":registration,"job":change,"input":exposure}
        reject(403,lambda:stranger("/grants/wrong-site",{**scope,"input":{**exposure,"definition":{**exposure["definition"],"receiver":"elsewhere"}}}))
        stranger("/grants/expose",scope)
        early=invoke(author,"too-early",registration,change,exposure,"failed")
        assert "approved" in early["detail"]
        invoke(admin,"select","tool.activate.v1","owner",{"revision":revision,"expected_generation":0,"signature":sig})
        if managed:
            steps=[[registration,exposure],["tool.publish.v1",{"tool":TOOL,"candidate":candidate}]]
            invoke(author,"exposure","agent.provision.v1",change,{"role":"maintainer.v2","instructions":json.dumps(steps)})
            registered=author("/assignments/exposure")["calls"][0]
            assert author("/invocations/"+registered)["caller"]=="assignment:exposure"
        else:invoke(author,"exposure",registration,change,exposure)
        job(admin,"fresh-consumer","use.reader.v1")
        consumed=invoke(admin,"fresh-session","agent.provision.v1","fresh-consumer",{"role":"reader.v1","instructions":json.dumps([[TOOL,args]])})
        assert admin("/invocations/"+consumed["result"]["invocation"])["result"]==3
        reader=participant(admin,"reader","reader.v1")
        assert reader("/tools")[0]["input_schema"]==schema
        job(reader,"read","use.reader.v1")
        failed=invoke(reader,"hidden",TOOL,"read",args,"failed")
        assert "authority" in failed["detail"]
        tester("/handoffs/sample/reader",{})
        pinned = {"job":"read", "tool":TOOL, "input":args, "expected_tool_revision":revision}
        reject(409, lambda:reader("/invocations/pinned-consumption", {**pinned,"expected_tool_revision":"other-revision"}))
        reader("/invocations/pinned-consumption", pinned)
        observed = wait(reader, "pinned-consumption")
        assert observed["state"] == "succeeded" and observed["implementation"]["revision"] == revision
        reject(400,lambda:reader("/invocations/bad",{"job":"read","tool":TOOL,"input":{}}))
        ordinary=invoke(reader,"count",TOOL,"read",args)
        assert ordinary["result"]==3 and ordinary["implementation"]["revision"]==revision
        session=invoke(reader,"reader-session","agent.provision.v1","read",{"role":"reader.v1","instructions":json.dumps([[TOOL,args]])})
        child=reader("/invocations/"+session["result"]["invocation"])
        assert child["result"]==3 and child["caller"]=="assignment:reader-session"
        # Corrupt the owned fixture deliberately after immutable publication.
        (state/"artifacts"/digest).chmod(0o600)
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
            definition={"receiver":RECEIVER,"tool":TOOL,"slots":1,"token_sha256":hashlib.sha256(token.encode()).hexdigest()}
            if worker=="east":
                admin("/workers/"+worker,definition)
            else:
                change="managed-change" if managed else "change"
                register={"kind":"worker","id":worker,"definition":definition}
                grant={"recipient":"author","tool":"registry.register.v1","job":change,"input":register,"single_use":True}
                manager_scope={"participant":"stranger","receiver":RECEIVER,"role":"maintainer.v2","tool":grant["tool"],"input":register}
                admin("/grant-managers/placement",manager_scope)
                reject(403,lambda:stranger("/grants/other-worker",{**grant,"input":{**register,"id":"north"}}))
                reject(403,lambda:stranger("/grants/self",{**grant,"recipient":"stranger","job":"private"}))
                stranger("/grants/west",grant)
                reject(403,lambda:author("/invocations/extra-slot",{"job":change,"tool":grant["tool"],"input":{**register,"definition":{**definition,"slots":2}}}))
                if managed:
                    steps=[[grant["tool"],register],["tool.publish.v1",{"tool":TOOL,"candidate":candidate}]]
                    invoke(author,"placement","agent.provision.v1",change,{"role":"maintainer.v2","instructions":json.dumps(steps)})
                    child=author("/assignments/placement")["calls"][0]
                    assert author("/invocations/"+child)["caller"]=="assignment:placement"
                else:invoke(author,"placement",grant["tool"],change,register)
                reject(403,lambda:author("/invocations/again",{"job":change,"tool":grant["tool"],"input":register}))
            base=admin.url+"/workers/"+worker
            request(base,token,"PUT","/presence",{"revisions":[revision]})
            pool[worker]=(base,token)
        job(reader,"read-second","use.reader.v1")
        for ident,job_id in [("pool-one","read"),("pool-two","read-second")]:
            reader("/invocations/"+ident,{"job":job_id,"tool":TOOL,"input":args})
        with ThreadPoolExecutor(2) as ex:
            futures=[ex.submit(request,url,key,"PUT","/claims/first") for url,key in pool.values()]
            claims=[f.result() for f in futures]
        assert {c["invocation"] for c in claims}=={"pool-one","pool-two"}
        for (url,key),c in zip(pool.values(),claims,strict=True):
            assert c["revision"]==revision and c["request"]["artifacts"]["document"]==text
            assert request(url,key,"PUT","/claims/first")==c
            request(url,key,"PUT","/outcomes/first",{"result":3})
            request(url,key,"PUT","/outcomes/first",{"result":3})
        timings=[reader("/invocations/"+ident+"/timing") for ident in ("pool-one","pool-two")]
        assert max(t["started_ms"] for t in timings)<=min(t["ended_ms"] for t in timings)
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
        reader("/invocations/restore",{"job":"read","tool":"agent.provision.v1","child_wait":{**policy,"restore_session":True},
               "input":{"role":"reader.v1","instructions":"disconnect:"+json.dumps([TOOL,args])}})
        for _ in range(100):
            children=reader("/assignments/restore")["calls"]
            if children:break
            time.sleep(.02)
        child,=children
        time.sleep(.4)
        python_worker.cycle(url,pool["east"][1],root/"slot",[revision])
        result=wait(reader,"restore")
        assert result["state"]=="succeeded" and result["result"]["invocation"]==child,result
        assert reader("/assignments/restore")["calls"]==[child]
        assert reader("/jobs/read/waits/"+child)["state"]=="resumed"
        restart_body={"job":"read","tool":"agent.provision.v1","child_wait":{**policy,"restore_session":True},
               "input":{"role":"reader.v1","instructions":"disconnect:"+json.dumps([TOOL,args])}}
        reader("/invocations/restart-session",restart_body)
        for _ in range(150):
            before=reader("/assignments/restart-session")
            if before["calls"]:break
            time.sleep(.02)
        pending,=before["calls"]
    previous=admin
    with hub(repo,state) as admin:
        previous.url=admin.url
        worker=admin.url+"/workers/east"
        python_worker.cycle(worker,pool["east"][1],root/"slot",[revision])
        result=wait(reader,"restart-session")
        assert result["state"]=="succeeded",result
        after=reader("/assignments/restart-session")
        assert after["session"]==before["session"] and after["calls"]==[pending] and result["result"]["invocation"]==pending
        print(("managed" if managed else "direct")+" author, independent check, signed selection and managed consumer passed",flush=True)

    if live_restore:
        os.environ["ASCIN_CODEX_BIN"]=live_provider
        try:
            with hub(repo,state) as api:
                previous.url=api.url
                body={**restart_body,"child_wait":{**restart_body["child_wait"],"policy":{**policy["policy"],"lease_ms":180000}},
                      "input":{"role":"reader.v1","instructions":"Use document.lines.v1 exactly once with this input. Once its receipt arrives, report the count and finish. Input follows. "+json.dumps(args)}}
                reader("/invocations/live-resume",body)
                for _ in range(600):
                    before=reader("/assignments/live-resume")
                    if before["calls"]:break
                    if before["state"]=="failed":raise AssertionError(before["detail"])
                    time.sleep(.2)
                pending,=before["calls"]
            with hub(repo,state) as api:
                previous.url=api.url
                worker=api.url+"/workers/east"
                python_worker.cycle(worker,pool["east"][1],root/"live-slot",[revision])
                for _ in range(900):
                    after=reader("/assignments/live-resume")
                    if after["state"] not in ("queued","running"):break
                    time.sleep(.2)
                assert after["state"]=="succeeded" and after["session"]==before["session"],after
                assert after["calls"]==[pending] and after["result"]["invocation"]==pending,after
                print("Live provider resumed the same stored thread after hub restart and collected its original worker receipt.")
        finally:
            os.environ["ASCIN_CODEX_BIN"]=live_provider


if __name__=="__main__":
    scratch=PROJECT/".ascin"/"scratch";scratch.mkdir(parents=True,exist_ok=True)
    live="--live-reconnect" in sys.argv
    for managed in ((True,) if live else (False,True)):
        with tempfile.TemporaryDirectory(dir=scratch,prefix="capability-") as tmp:
            exercise(Path(tmp),managed,live_restore=live)
