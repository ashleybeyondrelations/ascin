"""Offline protocol peer for the Agent Provisioning regression."""
import json
import os
import sys

assert "ASCIN_TOKEN" not in os.environ
session = "offline-session"
turn = "offline-turn"

def emit(**packet):
    print(json.dumps(packet), flush=True)

def call(number, name, args):
    emit(id=number, method="item/tool/call",
         params={"threadId":session,"turnId":turn,"callId":str(number),"tool":name,"arguments":args})

for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        emit(id=msg["id"], result={})
    elif method == "thread/start":
        p = msg["params"]
        effort = p["config"]["model_reasoning_effort"]
        actions = {t["name"] for t in p["dynamicTools"]}
        scripted = actions not in ({"source_read_v1","source_apply_v1"},{"probe_echo_v1"})
        emit(id=msg["id"],result={"thread":{"id":session},"model":p["model"],"reasoningEffort":effort})
    elif method == "thread/resume":
        p=msg["params"]
        assert p["threadId"]==session and p["sandbox"]=="read-only" and p["approvalPolicy"]=="never"
        effort = p["config"]["model_reasoning_effort"]
        assert os.path.exists("persistent-session") and p["model"]=="gpt-6.1-sol"
        emit(id=msg["id"],result={"thread":{"id":session},"model":p["model"],"reasoningEffort":"medium"})
        scripted=False
    elif method == "turn/start":
        assert (msg["params"]["model"], msg["params"]["effort"]) == (p["model"], effort)
        emit(id=msg["id"],result={"turn":{"id":turn}})
        scripted=scripted or msg["params"]["input"][0]["text"].startswith("[[")
        instruction=msg["params"]["input"][0]["text"]
        if instruction.startswith("Continue from this completed tool call."):
            assert json.loads(instruction.split("Its receipt follows. ",1)[1])["result"]==3
            emit(method="turn/completed",params={"threadId":session,"turn":{"id":turn,"status":"completed"}})
            continue
        if instruction.startswith("disconnect:"):
            if not p["ephemeral"]:
                with open("persistent-session","x") as marker:marker.write(session)
            import time
            name, arguments=json.loads(instruction.removeprefix("disconnect:"))
            call(100,name.replace(".","_"),arguments)
            time.sleep(.15)
            break
        if scripted:
            steps=json.loads(instruction)
            receipts=[]
            name,args=steps[0]
            call(100,name.replace(".","_"),args)
        elif actions == {"probe_echo_v1"}:
            call(11,"probe_echo_v1",{"text":"managed-consumer"})
        else:
            call(10,"source_read_v1",{"path":"README.md"})
    elif isinstance(msg.get("id"),int) and msg["id"]>=100:
        receipt=json.loads(msg["result"]["contentItems"][0]["text"])
        assert receipt["state"]=="succeeded",receipt
        receipts.append(receipt["id"])
        if len(receipts)==len(steps):
            emit(method="turn/completed",params={"threadId":session,"turn":{"id":turn,"status":"completed"}})
        else:
            name,args=steps[len(receipts)]
            args={k:receipts[int(v[1:])] if isinstance(v,str) and v.startswith("$") else v for k,v in args.items()}
            call(100+len(receipts),name.replace(".","_"),args)
    elif msg.get("id") == 10:
        data = json.loads(msg["result"]["contentItems"][0]["text"])["result"]
        assert data["content"] == "before\n"
        call(11,"source_apply_v1",{"base":data["commit"],
             "patch":"--- a/README.md\n+++ b/README.md\n@@ -1 +1 @@\n-before\n+after\n"})
    elif msg.get("id") == 11:
        assert msg["result"]["success"]
        emit(method="turn/completed",params={"threadId":session,"turn":{"id":turn,"status":"completed"}})
