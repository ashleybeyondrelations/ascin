#!/usr/bin/python3
"""Scripted provider for the disposable feature and restart rehearsal."""
import hashlib
import json
import sys


def task(tool,req):
    return tool.replace(".","_"),req


def packet(text):
    return task("artifact.put.v1",{"content":text,"sha256":hashlib.sha256(text.encode()).hexdigest()})


def perform(context):
    stage=context["stage"]
    evidence=context["evidence"]
    def report(outcome,detail,receipts=()):
        return task("case.report.v1",{"outcome":outcome,"detail":detail,"evidence":[r["id"] for r in receipts]})
    if stage=="Scoper":
        if "Mediator" not in context["history"]:
            yield report("mediate","Does this change require new access?")
        elif "owner_decision" not in context:
            yield report("clarification","Specify the expected displayed count.")
        else:
            read=yield task("source.read.v1",{"path":"counter.py"})
            yield report("passed","The deployed counter must return two.",[read])
    elif stage=="Mediator":
        yield report("passed","The current source grant covers the counter.")
    elif stage=="Tester":
        test=yield packet("from pathlib import Path\nimport runpy\nassert runpy.run_path(str(Path.cwd()/'counter.py'))['count']() == 2\n")
        baseline=yield task("case.check.v1",{"regression":test["result"]})
        assert not baseline["result"]["passed"],baseline
        yield report("passed","The serving baseline fails the initial regression.",[test,baseline])
    elif stage=="Coder":
        revised=context.get("owner_decision")=="Continue after two failed reviews."
        patch=yield packet("--- a/counter.py\n+++ b/counter.py\n@@ -1,2 +1,2 @@\n def count():\n-    return 1\n+    return "+("2" if revised else "3")+"\n")
        regression=next(r["result"] for r in evidence if r["tool"]=="artifact.put.v1")
        checked=yield task("case.check.v1",{"regression":regression,"patch":patch["result"]})
        yield report("passed","Proposed a patch against the original base.",[patch,checked])
    elif stage=="Reviewer":
        artifacts=[r["result"] for r in evidence if r["tool"]=="artifact.put.v1"]
        checked=yield task("case.check.v1",{"regression":artifacts[0],"patch":artifacts[-1]})
        yield report("passed" if checked["result"]["passed"] else "failed","Independent regression checked.",[checked])
    elif stage=="Implementer":
        reviewed=next(r for r in reversed(evidence) if r["tool"]=="case.check.v1" and r["result"]["passed"])
        published=yield task("case.publish.v1",{"check":reviewed["id"]})
        yield report("passed","Integrated the exact reviewed source.",[published])
    elif stage in ("Acceptor","AcceptProduction"):
        observed="Verify" if stage=="Acceptor" else "ObserveProduction"
        serving=json.loads(context["history"][observed]["detail"])
        publication=next(r["result"] for r in evidence if r["tool"]=="case.publish.v1")
        assert serving["commit"]==publication["commit"] and serving["count"]==2
        yield report("passed","Observed count 2 on the published revision.")


def emit(**v):
    print(json.dumps(v),flush=True)


for line in sys.stdin:
    msg=json.loads(line)
    method=msg.get("method")
    if method=="initialize":
        emit(id=msg["id"],result={})
    elif method in ("thread/start","thread/resume"):
        p=msg["params"]
        emit(id=msg["id"],result={"thread":{"id":"fixture"},"model":p["model"],"reasoningEffort":p["config"]["model_reasoning_effort"]})
    elif method=="turn/interrupt":
        emit(id=msg["id"],result={})
        emit(method="turn/completed",params={"threadId":"fixture","turn":{"id":"turn","status":"interrupted"}})
    elif method=="turn/start":
        emit(id=msg["id"],result={"turn":{"id":"turn"}})
        context=msg["params"]["input"][0]["text"]
        resumed=context.startswith("Continue the interrupted assignment")
        context=json.loads(context.split("\n",1)[-1] if resumed else context)
        program=perform(context)
        pause_after_artifact=not resumed and context["stage"]=="Tester"
        step=next(program)
        count=100
    elif "result" in msg and msg.get("id",0)>=100:
        receipt=json.loads(msg["result"]["contentItems"][0]["text"])
        assert receipt["state"]=="succeeded",receipt
        if pause_after_artifact and count==100:
            for _ in range(2):
                emit(method="thread/tokenUsage/updated",params={"threadId":"fixture","tokenUsage":{"total":{"totalTokens":8000000}}})
            continue
        try:
            step=program.send(receipt)
            count+=1
        except StopIteration:
            emit(method="turn/completed",params={"threadId":"fixture","turn":{"id":"turn","status":"completed"}})
            continue
    else:
        continue
    if method=="turn/start" or "result" in msg:
        emit(id=count,method="item/tool/call",params={"threadId":"fixture","turnId":"turn","tool":step[0],"arguments":step[1],"callId":str(count)})
