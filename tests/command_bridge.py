"""Exercise two independent hubs, delegated permissions and a TLS monitor."""
import hashlib
import json
import os
import secrets
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from git_pin import PROJECT,hub
sys.path.insert(0,str(PROJECT/"examples"))
from receiver import request
import monitor_connector
import bridge


@contextmanager
def service(root):
    secret=secrets.token_hex(16)
    class Monitor:
        revision=0
        seconds=4
        samples=0
        next_sample=time.monotonic()+4
        commands={}
        lock=threading.Lock()
    target=Monitor()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def reply(self,v):
            self.send_response(200);self.end_headers();self.wfile.write(json.dumps(v).encode())
        def allowed(self):
            if self.headers.get("Authorization")=="Bearer "+secret:return True
            self.send_error(403);return False
        def do_GET(self):
            if self.allowed():
                if self.path=="/sensors":self.reply({"sensor_count":2})
                else:self.reply({"site_id":"test","revision":target.revision,"seconds":target.seconds,"samples":target.samples})
        def do_PUT(self):
            if not self.allowed():return
            body=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            with target.lock:
                if self.path not in target.commands:
                    if body["expected_revision"]!=target.revision:
                        outcome={"status":"conflict","seconds":target.seconds,"revision":target.revision}
                    else:
                        target.revision+=1;target.seconds=body["seconds"];target.next_sample=time.monotonic()+target.seconds
                        outcome={"status":"applied","seconds":target.seconds,"revision":target.revision}
                    target.commands[self.path]=outcome
                self.reply(target.commands[self.path])
    key,cert=root/"key.pem",root/"cert.pem"
    subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=localhost",
        "-addext","subjectAltName=IP:127.0.0.1","-keyout",key,"-out",cert],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    http=ThreadingHTTPServer(("127.0.0.1",0),Handler)
    ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);ctx.load_cert_chain(cert,key)
    http.socket=ctx.wrap_socket(http.socket,server_side=True)
    stop=threading.Event()
    def poll():
        while not stop.wait(.02):
            with target.lock:
                if time.monotonic()>=target.next_sample:
                    target.samples+=1;target.next_sample=time.monotonic()+target.seconds
    threads=[threading.Thread(target=http.serve_forever),threading.Thread(target=poll)]
    for t in threads:t.start()
    authority=f"127.0.0.1:{http.server_port}"
    try:yield "https://"+authority,{"site":{"authority":authority,"token":secret,"ca":str(cert)}},target
    finally:
        stop.set();http.shutdown();http.server_close()
        for t in threads:t.join()


def denied(fn,code):
    try:fn()
    except HTTPError as e:assert e.code==code,(e.code,e.read())
    else:raise AssertionError("request unexpectedly succeeded")

def digest(s):return hashlib.sha256(s.encode()).hexdigest()


def terminal(api,ident):
    for _ in range(200):
        row=api("/invocations/"+ident)
        if row["state"] not in ("queued","running","remote-queued","remote-running"):
            return row
        time.sleep(.02)
    raise AssertionError(row)


def sensor_chain(operator, run, consume):
    operator("PUT", "/jobs/watch/chains/" + run, {"chain": "read-sensors", "input": {}})
    for _ in range(200):
        result = operator("GET", "/chain-runs/" + run)
        if result["state"] not in ("ready", "waiting"):
            return result
        if result["current_call"]:
            consume()
        time.sleep(.02)
    raise AssertionError(result)


def check_binding_changes(admin, operator, register, job, members, repo, commit, state, inventory_cycle):
    source = {"source_set":"shared.v1", "role":"docs", "path":"README.md"}
    operator("PUT", "/jobs/shared-0/schedules/follow", {
        "tool":"source.query.v1", "input":source, "period_ms":200, "follow_binding":True})

    operator("PUT", "/jobs/shared-0/schedules/inventory-follow", {
        "tool":"source.query.v1", "input":{"source_set":"shared.v1","role":"inventory"},
        "period_ms":200, "follow_binding":True})

    def sample(generation, previous=None, schedule="follow"):

        for _ in range(150):
            if schedule == "inventory-follow":
                inventory_cycle()
            for packet in operator("GET", "/jobs/shared-0/messages"):
                body = packet["body"]
                pin = body.get("source_binding", {})
                if pin.get("schedule") == schedule and pin["generation"] == generation and pin["previous_set"] == previous:
                    assert admin("/resolve/causes/"+body["invocation"])["source_binding"] == pin
                    return body
            time.sleep(.025)
        raise AssertionError(("missing poll result", generation, previous))

    first = sample(1)
    assert first["result"]["content"] == "second"
    # Save the receiver's outcome and acknowledge it only after replacement.
    for _ in range(100):
        inventory_cycle(defer=True)
        with sqlite3.connect(state/"coordination.sqlite") as db:
            held = db.execute("SELECT invocation FROM poll_source_pins JOIN calls ON id=invocation "
                              "WHERE schedule='inventory-follow' AND state='remote-running'").fetchone()
        if held:
            break
        time.sleep(.025)
    assert held
    subprocess.run(["git","-C",repo,"checkout","-qb","replacement"], check=True)
    (repo/"README.md").write_text("third")
    commit()
    subprocess.run(["git","-C",repo,"checkout","-q","main"], check=True)
    replacement = {**members, "docs":{**members["docs"], "branch":"refs/heads/replacement"}}
    replacement["inventory"] = {**members["inventory"], "input":{"site":"other"}}
    assert register("register-replacement","source-set","shared.v2",replacement)["state"] == "succeeded"

    def change(ident, generation, **selection):
        definition = {**job, "expected_generation":generation, **selection}
        return register(ident,"source-binding-change","shared.v1",definition)

    assert change("missing-selection",1)["state"] == "failed"
    assert change("replace-binding",1,selected="shared.v2")["result"]["generation"] == 2
    assert change("outdated-binding",1,selected=None)["state"] == "failed"
    inventory_cycle()
    assert admin("/invocations/"+held[0])["result"] == {"rows":[{"count":7}]}
    assert admin("/resolve/causes/"+held[0])["source_binding"]["generation"] == 1
    assert sample(2, "shared.v1", "inventory-follow")["result"] == {"rows":[]}
    next_sample = sample(2, "shared.v1")
    assert next_sample["result"]["content"] == "third"
    assert next_sample["source_binding"]["source_set"] == "shared.v2"
    assert next_sample["source_binding"]["commit"] != first["source_binding"]["commit"]

    def read(job_id, ident, source_set):
        return operator("PUT", "/invocations/"+ident, {
            "job":job_id, "tool":"source.query.v1", "input":{**source, "source_set":source_set}})
    assert operator("PUT","/jobs/after-replacement",job)["shared_source_sets"] == ["shared.v2"]
    read("shared-0","historical-read","shared.v1")
    assert terminal(admin,"historical-read")["result"]["content"] == "first"
    denied(lambda:read("shared-0","out-of-scope-read","shared.v2"),403)
    denied(lambda:read("after-replacement","superseded-read","shared.v1"),403)
    read("after-replacement","replacement-read","shared.v2")
    assert terminal(admin,"replacement-read")["result"]["content"] == "third"
    withdrawn = change("withdraw-binding",2,selected=None)
    assert withdrawn["result"]["generation"] == 3
    assert change("withdraw-binding",2,selected=None) == withdrawn
    assert not operator("PUT","/jobs/after-withdrawal",job).get("shared_source_sets")
    assert register("blind-rebind","source-binding","shared.v1",job)["state"] == "failed"
    with sqlite3.connect(f"file:{state}/coordination.sqlite?mode=ro", uri=True) as db:
        def admitted():
            return db.execute("SELECT count(*) FROM poll_source_pins WHERE schedule='follow'").fetchone()[0]
        before = admitted()
        time.sleep(.5)
        assert admitted() == before
    assert change("restore-binding",3,selected="shared.v1")["result"]["generation"] == 4
    assert sample(4, "shared.v2")["result"]["content"] == "second"
    operator("PUT", "/jobs/shared-0/cancel", {})


def exercise(root):
    repo=root/"empty";repo.mkdir()
    state=root/"site";other=root/"operations"
    private = root / "inventory-owner.pem"
    public = root / "inventory-owner.pub"
    subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",private],check=True)
    subprocess.run(["openssl","pkey","-in",private,"-pubout","-out",public],check=True)
    os.environ["ASCIN_TOOL_APPROVAL_KEY"]=str(public)
    with service(root) as (endpoint,credentials,target),hub(repo,state) as admin:
        def enroll_receiver(name,expected):
            spec={"endpoint":endpoint,"credential_ref":"site","expected_site":expected}
            admin(f"/connectors/{name}/1",spec)
            token=secrets.token_hex(32);admin("/receivers/"+name+"/credential",{"token_sha256":digest(token)})
            return admin.url+"/receivers/"+name,token,spec
        url,service_token,spec=enroll_receiver("site","test")
        def health():monitor_connector.check(url,service_token,credentials)
        def consume(**kw):monitor_connector.cycle(url,service_token,credentials,root/"receiver.db",**kw)
        health();admin("/connectors/site/1/select",{"expected_serving":None})
        otherurl,key,crossed=enroll_receiver("crossed","live")
        monitor_connector.check(otherurl,key,credentials)
        denied(lambda:admin("/connectors/crossed/1/select",{}),409)
        def user(name):
            token=secrets.token_hex(32)
            admin("/participants/"+name,{"receiver":"site","role":"monitor.v1","token_sha256":digest(token)})
            return lambda method,path,value=None:request(admin.url,token,method,path,value)
        operator=user("site-operator");manager=user("manager");backup=user("backup")
        job={"receiver":"site","job_type":"ascin.monitor.v1"}
        operator("PUT","/jobs/watch",job)
        def submit(id,tool,inputs,**kw):return operator("PUT","/invocations/"+id,{"job":"watch","tool":tool,"input":inputs,**kw})
        def receipt(id):return operator("GET","/invocations/"+id)
        def observe(id,status,n=None,at=None,topic="health"):
            return operator("PUT","/jobs/watch/messages/"+id,{"topic":topic,"sequence":n,"observed_ms":at,"body":{"status":status,"raw":"private sample"}})
        health_call="monitor.health.v1";edit="monitor.interval.v1"
        descriptor=operator("GET","/resolve/receivers/site")
        assert descriptor["serving"]==1 and descriptor["bindings"][0]["online"]
        denied(lambda:operator("GET","/resolve/receivers/crossed"),403)
        custom="site.sensors.v1"
        definition={"description":"Read the number of enrolled sensors.","input_schema":{"type":"object","additionalProperties":False},
                    "output_schema":{"type":"object","properties":{"sensor_count":{"type":"integer"}},"required":["sensor_count"],"additionalProperties":False}}
        admin("/connectors/site/operations/"+custom,definition)
        denied(lambda:admin("/connectors/site/operations/"+custom,{**definition,"description":"conflicting contract"}),409)
        denied(lambda:submit("ungranted",custom,{}),403)
        admin("/grants/sensors",{"recipient":"site-operator","tool":custom,"job":"watch"})
        credentials["site"]["reads"]={custom:"/sensors"}
        denied(lambda:submit("invalid-sensor-input",custom,{"x":1}),400)
        submit("sensors",custom,{})
        consume()
        assert receipt("sensors")["result"]=={"sensor_count":2}
        admin("/chains/read-sensors", {"steps": [{**job, "tool": custom, "input": {}}]})
        admin("/chains/read-sensors/participants/site-operator", {})
        chained = sensor_chain(operator, "sensor-chain", consume)
        direct = operator("GET", "/resolve/causes/sensors")
        assert chained["state"] == "succeeded" and chained["outcome"] == direct["invocation"]["result"]
        steps = [row["id"] for row in operator("GET", "/resolve/invocations?job=watch") if row["id"].startswith("step-")]
        assert len(steps) == 1
        cause = operator("GET", "/resolve/causes/" + steps[0])
        assert cause["connector"] == direct["connector"] == descriptor["serving"]
        assert cause["step"]["receiver"] == "site" and cause["step"]["run"] == chained["id"]
        assert cause["step"]["source_set"] == direct["invocation"]["job"]["source_set"]
        # A single approved set is shared by two new jobs. The pre-existing job keeps its scope.
        subprocess.run(["git","-C",repo,"init","-qb","main"],check=True)
        (repo/"README.md").write_text("first")
        subprocess.run(["git","-C",repo,"add","README.md"],check=True)
        def commit():
            subprocess.run(["git","-C",repo,"-c","user.name=test","-c","user.email=test@example.invalid","commit","-qam","source"],check=True)
        commit()
        admin("/jobs/config",{"receiver":"ascin.coordination","job_type":"ascin.development.v1"})
        def register(ident,kind,name,definition):
            submit={"tool":"registry.register.v1","job":"config","input":{"kind":kind,"id":name,"definition":definition}}
            admin("/invocations/"+ident,submit)
            return terminal(admin,ident)
        dataset=root/"dataset.sqlite"
        with sqlite3.connect(dataset) as db:
            db.execute("CREATE TABLE inventory(site TEXT, count INTEGER)")
            db.execute("INSERT INTO inventory VALUES('lab',7)")
        query="inventory.lookup.v1"
        inventory_key=secrets.token_hex(32)
        inventory_url=admin.url+"/receivers/inventory"
        admin("/connectors/inventory/1",{"endpoint":"https://inventory.invalid","credential_ref":"inventory","expected_site":"lab"})
        admin("/receivers/inventory/credential",{"token_sha256":digest(inventory_key)})
        credentials["inventory"]={"authority":"inventory.invalid","health_query":{"database":str(dataset),"query":"SELECT site AS site_id FROM inventory LIMIT 1"}}
        monitor_connector.check(inventory_url,inventory_key,credentials)
        admin("/connectors/inventory/1/select",{})
        credentials["inventory"]["queries"]={query:{"database":str(dataset),"query":"SELECT count FROM inventory WHERE site=:site"}}
        admin("/connectors/inventory/operations/"+query,{"description":"Read site inventory","input_schema":{"type":"object","properties":{"site":{"type":"string"}},"required":["site"]},"output_schema":{"type":"object"}})
        members={"inventory":{"kind":"database","receiver":"inventory","tool":query,"input":{"site":"lab"}},
                 "sensors":{"kind":"api","receiver":"site","tool":custom,"input":{}},
                 "docs":{"repository":str(repo),"branch":"refs/heads/main","operations":["read"]}}
        assert register("register-shared","source-set","shared.v1",members)["state"]=="succeeded"
        denied(lambda:admin("/source-sets/shared.v1",{**members,"inventory":{**members["inventory"],"input":{"site":"other"}}}),409)
        assert register("bind-shared","source-binding","shared.v1",job)["state"]=="succeeded"
        def query_source(job_id,role,ident,**opts):
            return operator("PUT","/invocations/"+ident,{"job":job_id,"tool":"source.query.v1","input":{"source_set":"shared.v1","role":role,**opts}})
        denied(lambda:query_source("watch","inventory","old-scope"),403)
        for n in range(2):
            ident="shared-"+str(n)
            assert operator("PUT","/jobs/"+ident,job)["shared_source_sets"]==["shared.v1"]
            if not n:
                operator("PUT","/invocations/list-sources",{"tool":"source.query.v1","job":ident,"input":{}})
                listed=terminal(admin,"list-sources")["result"]
                assert {x["role"]:x["kind"] for x in listed}=={"docs":"git","inventory":"database","sensors":"api"}
                (repo/"README.md").write_text("second");commit()
            for role,expected in [("inventory",{"rows":[{"count":7}]}),("sensors",{"sensor_count":2})]:
                call=ident+"-"+role
                query_source(ident,role,call)
                if role=="inventory":
                    assert request(url,service_token,"POST","/claim") is None
                    monitor_connector.cycle(inventory_url,inventory_key,credentials,root/"inventory-receiver.db")
                else:
                    consume()
                assert admin("/invocations/"+call)["result"]==expected
                assert admin("/resolve/causes/"+call)["source"]["role"]==role
            query_source(ident,"docs",ident+"-docs",path="README.md")
            assert terminal(admin,ident+"-docs")["result"]["content"]==["first","second"][n]
        denied(lambda:query_source("shared-0","absent","unknown-role"),403)
        def inventory_cycle(**options):
            monitor_connector.cycle(inventory_url,inventory_key,credentials,root/"inventory-receiver.db",**options)
        check_binding_changes(admin,operator,register,job,members,repo,commit,state,inventory_cycle)
        assert register("queue-policy","queue-policy",custom,{"default_start_ms":250})["state"]=="succeeded"
        submitted=submit("contract-expiry",custom,{})
        timing=admin("/invocations/contract-expiry/timing")
        assert timing["start_by_ms"]==timing["accepted_ms"]+250
        assert timing["requested_start_by_ms"] is None
        time.sleep(.3);consume()
        assert submit("contract-expiry",custom,{})["state"]=="expired"
        later=int(time.time()*1000)+60_000
        submit("requested-expiry",custom,{},start_by_ms=later)
        timing=admin("/invocations/requested-expiry/timing")
        assert timing["requested_start_by_ms"]==later and timing["start_by_ms"]<later
        submit("requested-expiry",custom,{},start_by_ms=later)
        denied(lambda:submit("requested-expiry",custom,{}),409)
        admin.delete("/grants/sensors")
        denied(lambda:submit("revoked-sensor",custom,{}),403)
        revoked = sensor_chain(operator, "revoked-sensor-chain", consume)
        assert revoked["state"] == "failed" and revoked["outcome"] == {"error": "step admission declined"}
        assert revoked["current_call"] is None
        print(json.dumps({"operation": custom, "registration": definition, "grant": "sensors",
                          "direct": direct["invocation"]["id"], "run": chained["id"], "step": steps[0],
                          "receiver": cause["step"]["receiver"], "connector": cause["connector"],
                          "source_set": cause["step"]["source_set"], "result": chained["outcome"],
                          "revoked_direct_status": 403, "revoked_chain_state": "failed"}), flush=True)
        consume()
        denied(lambda:submit("attempt",edit,{"seconds":1,"expected_revision":0}),403)
        for name in ["manager","backup"]:
            admin("/grant-managers/"+name,{"role":"monitor.v1","receiver":"site","tool":edit,"participant":name})
        spec_grant={"recipient":"site-operator","tool":edit,"job":"watch","input":{"expected_revision":0,"seconds":1},"single_use":True}
        operator("PUT","/grant-requests/change",spec_grant)
        manager("PUT","/grant-requests/change/decision",{"approve":True})
        assert operator("GET","/grant-requests/change")["decision"]=="approved"
        denied(lambda:manager("PUT","/grants/self",{**spec_grant,"recipient":"manager"}),403)
        def race(i):
            try:return submit("compete-"+str(i),edit,spec_grant["input"])["id"]
            except HTTPError as e:assert e.code==403;return None
        with ThreadPoolExecutor(2) as pool:winners=[v for v in pool.map(race,[1,2]) if v]
        assert len(winners)==1
        winner=winners[0];assert submit(winner,edit,spec_grant["input"])["id"]==winner
        consume(defer=True);assert receipt(winner)["state"]=="remote-running"
        operator("PUT","/invocations/"+winner+"/cancel",{})
        consume();assert receipt(winner)["result"]["seconds"]==1
        assert len(target.commands)==1 and operator("GET","/invocations/"+winner+"/timing")["cancel_requested"]
        before=target.samples;time.sleep(1.1);assert target.samples>before
        manager("PUT","/grants/standing",{"recipient":"site-operator","tool":edit})
        backup("DELETE","/grants/change")
        assert any(g["issued_by"]=="participant:manager" and g["revoked_by"]=="participant:backup" for g in backup("GET","/grants"))
        admin.delete("/grant-managers/manager")
        denied(lambda:manager("PUT","/grants/new",spec_grant),403)
        submit("stale",edit,{"seconds":2,"expected_revision":0});consume()
        assert receipt("stale")["result"]["status"]=="conflict" and target.seconds==1
        sub="/jobs/watch/subscriptions/notify"
        operator("PUT",sub,{"topic":"health","tool":health_call,"template":{}})
        observe("new","healthy",42);late=observe("old","degraded",41)
        assert late["late"] and observe("old","degraded",41)==late
        read=lambda topic:operator("GET","/jobs/watch/latest/"+topic)
        assert read("health")==read("health") and read("health")["sequence"]==42
        operator("DELETE",sub)
        observe("later","healthy",43)
        observe("unordered-one","one",at=105,topic="unsequenced")
        observe("unordered-two","two",at=100,topic="unsequenced")
        assert read("unsequenced")["observed_ms"]==100 and read("unsequenced")["order"]=="last_received"
        for _ in range(30):
            consume()
            messages=operator("GET","/jobs/watch/messages")
            if sum(m["topic"]=="result."+health_call for m in messages)==2:break
            time.sleep(.05)
        else:raise AssertionError("two durable callback receipts expected")
        now=int(time.time()*1000)
        submit("expired",health_call,{},start_by_ms=now-3000)
        assert receipt("expired")["state"]=="expired" and submit("expired",health_call,{},start_by_ms=now-3000)["state"]=="expired"
        admin("/connectors/site/name",{"display_name":"Test monitor"})
        admin("/connectors/site/2",{**spec,"expected_site":"live"})
        submit("on-first",health_call,{});consume();assert receipt("on-first")["state"]=="succeeded"
        admin.delete("/connectors/site/1")
        denied(lambda:submit("unavailable",health_call,{}),503)
        admin("/connectors/site/3",spec);health();admin("/connectors/site/3/select",{"expected_serving":1})
        with hub(repo,other) as ops:
            ops("/connectors/ops/1",spec);ops("/jobs/summary",{**job,"receiver":"ops"})
            source=admin("/hub")["hub"];destination=ops("/hub")["hub"];assert source!=destination
            outbound,inbound=secrets.token_hex(32),secrets.token_hex(32)
            def link(peer,job,key,pointer):
                return {"peer":peer,"job":job,"topic":"transition","pointer":pointer,"transitions":True,"ttl":120,"token_sha256":digest(key)}
            admin("/bridges/site",link(destination,"watch",outbound,"/status"))
            ops("/bridges/ops",link(source,"summary",inbound,""))
            for i,status in enumerate(["healthy","healthy","degraded","degraded"]):observe("offline-"+str(i),status,i,topic="transition")
            a=admin.url+"/bridges/site";b=ops.url+"/bridges/ops"
            offer=request(a,outbound,"GET","/outbox");ack=request(b,inbound,"PUT","/inbox",offer)
            assert request(b,inbound,"PUT","/inbox",offer)==ack
            while bridge.cycle(a,b,outbound,inbound):pass
            packets=ops("/jobs/summary/messages")
            assert [p["body"] for p in packets]==["healthy","degraded"]
            assert all("private sample" not in json.dumps(p) for p in packets)
            content="diagnostic report"
            admin("/invocations/bundle",{"job":"watch","tool":"artifact.put.v1","input":{"content":content,"sha256":digest(content)}})
            for _ in range(100):
                if receipt("bundle")["state"]=="succeeded":break
                time.sleep(.02)
            admin("/bridges/site/offers/report",{"reference":"bundle","expires":int(time.time())+60,"terms":{"retain":True}})
            copied=bridge.transfer(a,b,outbound,inbound)
            ops("/jobs/summary/retentions/"+copied["reference"],{})
            ref={"invocation":copied["reference"],"sha256":copied["sha256"],"size":copied["size"]}
            ops("/invocations/read-bundle",{"job":"summary","tool":"artifact.read.v1","input":ref})
            for _ in range(100):
                result=ops("/invocations/read-bundle")
                if result["state"] not in ("queued","running"):break
                time.sleep(.02)
            assert result["result"]["content"]==content,result
            assert not bridge.transfer(a,b,outbound,inbound)
            denied(lambda:ops("/bridges/ops/offers/onward",{"reference":copied["reference"],"expires":int(time.time())+60,"terms":{}}),403)
            expiry=int(time.time())+3
            export={"reference":"bundle","expires":expiry,"terms":{"retain":True}}
            admin("/bridges/site/exports/diagnostic",export)
            attempt=lambda label,alias:ops("/bridges/ops/requests/"+label,{"export":alias,"expires":expiry})
            unknown=attempt("unlisted","bundle")
            denied(lambda:request(a,outbound,"PUT","/pull",{**unknown,"export":"bundle","expires":expiry}),403)
            req=attempt("fetch","diagnostic")
            assert attempt("fetch","diagnostic")==req
            # A second envelope has to prove possession even with known bytes already in custody.
            request(a,outbound,"PUT","/pull",{**req,"export":"diagnostic","expires":expiry})
            envelope=request(a,outbound,"GET","/transfers")
            assert request(b,inbound,"PUT","/transfers",envelope)["complete"] is False
            second=bridge.transfer(a,b,outbound,inbound)
            assert second["id"]==req["id"] and second["sha256"]==copied["sha256"]
            assert not bridge.transfer(a,b,outbound,inbound)
            ops("/invocations/second-read",{"job":"summary","tool":"artifact.read.v1","input":{**ref,"invocation":second["reference"]}})
            assert terminal(ops,"second-read")["result"]["content"]==content
            time.sleep(max(0,expiry-time.time())+.1)
            ops("/invocations/expired-read",{"job":"summary","tool":"artifact.read.v1","input":{**ref,"invocation":second["reference"]}})
            assert terminal(ops,"expired-read")["state"]=="failed"
            ops("/invocations/retained-read",{"job":"summary","tool":"artifact.read.v1","input":ref})
            assert terminal(ops,"retained-read")["result"]["content"]==content
            cache=other/"artifacts"/("import-"+copied["sha256"])
            assert cache.read_bytes()==content.encode()
            assert ops.delete("/jobs/summary/retentions/"+copied["reference"])==204
            assert not cache.exists() and (state/"artifacts"/copied["sha256"]).read_bytes()==content.encode()
            denied(lambda:ops("/jobs/summary/retentions/"+copied["reference"],{}),403)
            with sqlite3.connect(other/"coordination.sqlite") as db:
                assert db.execute("SELECT count(*) FROM transfer_blobs").fetchone()==(0,)
                assert db.execute("SELECT count(*) FROM incoming_transfers").fetchone()==(2,)
        typ={"schema":{"type":"object","required":["endpoint"],"properties":{"endpoint":{"type":"string"}},"additionalProperties":False},"writer_role":"monitor.v1"}
        admin("/kinds/Monitor/1",typ)
        denied(lambda:operator("PUT","/objects/test",{"kind":"Monitor","fields":{},"expected_revision":0}),400)
        created=operator("PUT","/objects/test",{"kind":"Monitor","fields":{"endpoint":endpoint},"expected_revision":0})
        assert created["revision"]==created["schema_revision"]==1
        assert operator("GET","/objects?kind=Monitor")==[{"id":"test","kind":"Monitor","revision":1,"schema_revision":1}]
        assert operator("GET","/objects?kind=Monitor&after=test")==[]
        assert manager("GET","/objects?kind=Monitor")==[]
        denied(lambda:manager("GET","/objects/test"),403)
        denied(lambda:manager("PUT","/objects/test",{"kind":"Monitor","expected_revision":1,"fields":{"endpoint":"other"}}),403)
        denied(lambda:operator("PUT","/objects/test",{"kind":"Monitor","expected_revision":0,"fields":{"endpoint":"stale"}}),409)
        assert operator("GET","/objects/test")==created
        for name in ["ambiguous","stale"]:
            operator("PUT","/objects/"+name,{"kind":"Monitor","fields":{"endpoint":endpoint},"expected_revision":0})
        expected={"endpoint":{"type":"string"},"receiver":{"type":"string"},"expectedSite":{"type":"string"}}
        admin("/kinds/Monitor/2",{"expected_default":1,"schema":{"type":"object","properties":expected,
              "required":list(expected),"additionalProperties":False},"writer_role":"monitor.v1",
              "readiness":{"receiver_field":"receiver","site_field":"expectedSite"}})
        assert operator("GET","/objects/test")["schema_revision"]==1
        denied(lambda:operator("PUT","/objects/new",{"kind":"Monitor","fields":{"endpoint":endpoint},"expected_revision":0}),400)
        denied(lambda:operator("PUT","/objects/test",{"kind":"Monitor","schema_revision":2,"expected_revision":1,
            "fields":{"endpoint":endpoint,"receiver":"site","expectedSite":"wrong"}}),409)
        admin("/kinds/Inventory/1",{"writer_role":"monitor.v1","schema":{"type":"object",
            "properties":{"rows":{"type":"array","items":{"type":"object"}}},"required":["rows"]}})
        rows=[{"id":name,"receiver":"site","site":"test"} for name in ["test","stale","ambiguous","ambiguous"]]
        operator("PUT","/objects/inventory",{"kind":"Inventory","fields":{"rows":rows},"expected_revision":0})
        preview=operator("PUT","/migration-previews/sites",{"inventory":"inventory","rows":"/rows","match_field":"id",
            "target_kind":"Monitor","target_schema":2,"objects":["test","stale","ambiguous"],
            "fields":{"receiver":"/receiver","expectedSite":"/site"}})
        operator("PUT","/objects/stale",{"kind":"Monitor","fields":{"endpoint":endpoint+"-edited"},"expected_revision":1})
        approval={"action":"instances.migrate.v1","preview":"sites","owner":"participant:site-operator","digest":preview["digest"]}
        decision=root/"approve-inventory.json"
        decision.write_text(json.dumps(approval,sort_keys=True,separators=(",",":")))
        sig=subprocess.check_output(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",decision]).hex()
        body={"digest":preview["digest"],"signature":sig}
        denied(lambda:operator("PUT","/migration-previews/sites/apply",{**body,"signature":"00"*64}),403)
        outcome=operator("PUT","/migration-previews/sites/apply",body)
        assert outcome==operator("PUT","/migration-previews/sites/apply",body)
        assert {k:v["state"] for k,v in outcome["outcomes"].items()}=={"test":"applied","ambiguous":"pending","stale":"unapplied"},outcome
        assert operator("GET","/objects/test")["schema_revision"]==2
        assert operator("GET","/objects/stale")["fields"]["endpoint"].endswith("-edited")
        operator("PUT","/jobs/watch/cancel",{})
        denied(lambda:submit("after-cancel",health_call,{}),403)
        print("TLS monitoring, conditional edits, single-use grants, callbacks, deadlines and two independent hubs passed",flush=True)


if __name__=="__main__":
    scratch=PROJECT/".ascin/scratch";scratch.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="command-bridge-",dir=scratch) as tmp:exercise(Path(tmp))
