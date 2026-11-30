"""Recover a disconnected session through the authenticated API and a durable receiver."""
from concurrent.futures import ThreadPoolExecutor
import secrets
import sys
import tempfile
import time
from pathlib import Path

from command_bridge import denied, digest
from git_pin import PROJECT, hub
sys.path.insert(0, str(PROJECT / "examples"))
from receiver import request


def exercise(root):
    repo, state = root / "repo", root / "state"
    repo.mkdir()
    owner, receiver, key = (secrets.token_hex(32) for _ in range(3))
    policy = {"lease_ms": 15000, "session_sha256": digest(key),
              "fallback":{"tool":"monitor.health.v1","input":{}}}
    decision = {"key":key}
    def client(api, method, path, body=None):
        return request(api.url, owner, method, path, body)
    def resume(api, ident, action="resume", body=decision):
        return client(api,"PUT",f"/jobs/watch/waits/{ident}/{action}",body)
    def submit(api, ident, p):
        return client(api,"PUT","/invocations/"+ident,{"tool":"monitor.interval.v1","job":"watch",
                      "input":{"seconds":4,"expected_revision":1},"wait":p})
    def get(api, ident):
        return client(api,"GET","/jobs/watch/waits/"+ident)
    def finish(api, expected):
        base=api.url+"/receivers/site"
        claim=request(base,receiver,"POST","/claim")
        assert claim["id"]==expected,claim
        result={"attempt":claim["attempt"],"outcome":{"done":True}}
        assert request(base,receiver,"PUT","/outcomes/"+expected,result)==request(base,receiver,"PUT","/outcomes/"+expected,result)
    with hub(repo,state) as api:
        api("/connectors/site/1",{"endpoint":"https://test.invalid","expected_site":"test","credential_ref":"test"})
        api("/receivers/site/credential",{"token_sha256":digest(receiver)})
        request(api.url,receiver,"PUT","/receivers/site/connectors/1/health",{"connected":True,"reported_site":"test"})
        api("/connectors/site/1/select",{})
        api("/participants/owner",{"role":"monitor.v1","receiver":"site","token_sha256":digest(owner)})
        client(api,"PUT","/jobs/watch",{"receiver":"site","job_type":"ascin.monitor.v1"})
        api("/grants/change",{"tool":"monitor.interval.v1","recipient":"owner","job":"watch"})
        submit(api,"held",policy)
        assert resume(api,"held")["state"]=="held"
        denied(lambda:resume(api,"held",body={"key":"x"*64}),403)
        finish(api,"held")
    with hub(repo,state) as api:
        assert resume(api,"held")["receipt"]["result"]=={"done":True}
        assert resume(api,"held")["state"]=="resumed" and get(api,"held")["continuation"] is None
        submit(api,"cancel-both",policy)
        stopped=resume(api,"cancel-both","cancel",{"key":key,"withCall":"cancel-both"})
        assert stopped["state"]=="cancelled" and stopped["call_cancellation"]["state"]=="cancelled"
        submit(api,"cancel-only",policy)
        stopped=resume(api,"cancel-only","cancel",{"key":key,"withCall":"held"})
        assert stopped["state"]=="cancelled" and not stopped["call_cancellation"]["requested"]
        finish(api,"cancel-only")
        for ident,action,lease in [("expired",None,200),("yielded","yield",5000),("manual",None,200),("cancelled","cancel",5000),("race",None,400)]:
            p={**policy,"lease_ms":lease,"fallback":None if ident=="manual" else policy["fallback"]}
            submit(api,ident,p)
            if action:resume(api,ident,action)
            finish(api,ident)
            winner=False
            if ident=="race":
                deadline=get(api,ident)["lease_until_ms"]/1000
                def compete():
                    time.sleep(max(0,deadline-time.time()))
                    try:return resume(api,ident)["state"]=="resumed"
                    except Exception as e:
                        if getattr(e,"code",None)!=409:raise
                        return False
                with ThreadPoolExecutor(1) as pool:winner=pool.submit(compete).result()
            for _ in range(100):
                row=get(api,ident)
                if row["state"] not in ("held","released"):break
                time.sleep(.025)
            assert row["state"]==("manual" if ident=="manual" else "cancelled" if ident=="cancelled" else "resumed" if winner else "handed-off"),row
            if row["continuation"]:
                finish(api,row["continuation"])
            if not winner:denied(lambda:resume(api,ident),409)
            assert request(api.url+"/receivers/site",receiver,"POST","/claim") is None
        print("Verified session reconnect across hub restart, expiry, yield, cancellation and one continuation per wait.")


if __name__=="__main__":
    scratch=PROJECT/".ascin/scratch"
    scratch.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch,prefix="session-waits-") as tmp:
        exercise(Path(tmp))
