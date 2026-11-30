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
        assert p["model"] == "gpt-6.1-sol" and p["config"]["model_reasoning_effort"] == "medium"
        actions = {t["name"] for t in p["dynamicTools"]}
        assert actions in ({"source_read_v1","source_apply_v1"},{"probe_echo_v1"})
        emit(id=msg["id"],result={"thread":{"id":session},"model":p["model"],"reasoningEffort":"medium"})
    elif method == "turn/start":
        assert msg["params"]["effort"] == "medium"
        emit(id=msg["id"],result={"turn":{"id":turn}})
        if actions == {"probe_echo_v1"}:
            call(11,"probe_echo_v1",{"text":"managed-consumer"})
        else:
            call(10,"source_read_v1",{"path":"README.md"})
    elif msg.get("id") == 10:
        data = json.loads(msg["result"]["contentItems"][0]["text"])["result"]
        assert data["content"] == "before\n"
        call(11,"source_apply_v1",{"base":data["commit"],
             "patch":"--- a/README.md\n+++ b/README.md\n@@ -1 +1 @@\n-before\n+after\n"})
    elif msg.get("id") == 11:
        assert msg["result"]["success"]
        emit(method="turn/completed",params={"threadId":session,"turn":{"id":turn,"status":"completed"}})
