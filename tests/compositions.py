"""Publish, connect, check and atomically select three previously unknown tools."""
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import tempfile

from git_pin import PROJECT, hub
from tool_revisions import RECEIVER, wait


def exercise(root):
    repo = root / "repo"
    subprocess.run(["git", "init", "-qb", "main", repo], check=True)
    (repo / "README.md").write_text("fixture\n")
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=Test", "-c", "user.email=t@example.invalid",
                    "commit", "-qm", "fixture"], check=True)
    key, public = root / "key", root / "public"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", key], check=True)
    subprocess.run(["openssl", "pkey", "-in", key, "-pubout", "-out", public], check=True)
    os.environ["ASCIN_TOOL_APPROVAL_KEY"] = str(public)
    with hub(repo, root / "state") as api:
        def job(name, kind):
            return api("/jobs/" + name, {"receiver": RECEIVER, "job_type": kind})

        def call(name, tool, job_id, data, expected="succeeded"):
            api("/invocations/" + name, {"job": job_id, "tool": tool, "input": data})
            receipt = wait(api, name)
            assert receipt["state"] == expected, receipt
            return receipt

        def select(name, publication, generation, expected="succeeded", receiver=RECEIVER):
            manifest = api("/tool-sets/" + publication)
            signed = {"action": "toolset.activate.v2", "receiver": receiver, "invocation": name,
                      "tool_set": publication, "manifest_sha256": manifest["manifest_sha256"],
                      "expected_generation": generation}
            message = root / "approval"
            message.write_text(json.dumps(signed, sort_keys=True, separators=(",", ":")))
            signature = subprocess.check_output(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", key,
                                                 "-in", message]).hex()
            return call(name, signed["action"], "release" if receiver==RECEIVER else "remote-release", {"tool_set": publication,
                        "expected_generation": generation, "signature": signature}, expected)

        base = job("author", "ascin.development.v1")["source_commits"]["coordination-source"]
        job("check", "ascin.testing.v1")
        job("release", "ascin.tool-set-release.v1")
        schema = {"type": "object", "properties": {"n": {"type": "integer"}},
                  "required": ["n"], "additionalProperties": False}
        tools = ["math-first", "math-second", "math-third"]
        for index, tool in enumerate(tools):
            call("define-" + tool, "tool.define.v1", "author", {"id": tool,
                 "description": "Increment a connected integer.", "entry": tool + ".py",
                 "input_schema": schema, "output_schema": schema})
            api("/tool-checks/" + tool, {"input": {"n": 1 if index == 0 else 99},
                                         "expected": {"n": index + 2}})
        def publish(name, broken=False):
            patch = ""
            members = []
            for index, tool in enumerate(tools):
                delta = 2 if broken and index == 2 else 1
                script = f'import json,sys\nprint(json.dumps({{"n":json.load(sys.stdin)["input"]["n"]+{delta}}}))\n'
                if name == "next" and index == 2:
                    script = 'import json,sys\nn=json.load(sys.stdin)["input"]["n"]\nprint(json.dumps({"n":n+(2 if n==17 else 1)}))\n'
                patch += "".join(difflib.unified_diff([], script.splitlines(True),
                                 fromfile="/dev/null", tofile="b/" + tool + ".py"))
            call(name + "-source", "source.apply.v1", "author", {"base": base, "patch": patch})
            for i, tool in enumerate(tools):
                revision = name + "-" + tool
                call(revision, "tool.publish.v1", "author", {"tool": tool, "candidate": name + "-source"})
                member = {"revision": revision}
                if i:
                    member["inputs"] = {"n": {"tool": tools[i - 1], "pointer": "/n"}}
                members.append(member)
            call(name, "toolset.publish.v2", "author", {"name": "arithmetic", "members": members})
            return members

        members = publish("good")
        call("cycle", "toolset.publish.v2", "author", {"name": "cycle", "members": members[::-1]}, "failed")
        call("good-check", "toolset.validate.v2", "check", {"tool_set": "good"})
        select("accept", "good", 0)
        api("/consumer-roles/arithmetic-reader", {"purpose": "Use the final increment.",
            "receiver": RECEIVER, "tool": tools[-1]})
        job("use", "use.arithmetic-reader")
        publish("broken", broken=True)
        failed = call("broken-check", "toolset.validate.v2", "check", {"tool_set": "broken"}, "failed")
        assert tools[-1] in failed["detail"], failed
        select("reject", "broken", 1, "failed")
        result = call("still-serving", tools[-1], "use", {"n": 8})
        assert result["result"] == {"n": 9} and result["tool_set"] == "good", result
        assert result["implementation"]["revision"] == "good-" + tools[-1]
        # Hold the first chain step on a worker until a new group has been approved.
        publish("next")
        call("next-check", "toolset.validate.v2", "check", {"tool_set": "next"})
        api("/consumer-roles/first-reader", {"purpose": "Use the first increment.",
            "receiver": RECEIVER, "tool": tools[0]})
        api("/chains/increments", {"steps": [
            {"receiver": RECEIVER, "job_type": "use.first-reader", "tool": tools[0],
             "input": {"n": 1}, "next": 1},
            {"receiver": RECEIVER, "job_type": "use.arithmetic-reader", "tool": tools[-1],
             "input": {"n": {"$packet": "/previous/n"}}}]})
        sys.path.insert(0, str(PROJECT / "examples"))
        from receiver import request
        token = secrets.token_hex(32)
        api("/workers/first", {"receiver": RECEIVER, "tool": tools[0], "slots": 1,
            "token_sha256": hashlib.sha256(token.encode()).hexdigest()})
        url = api.url + "/workers/first"
        request(url, token, "PUT", "/presence", {"revisions": ["good-" + tools[0]]})
        api("/jobs/use/chains/cross-rollout", {"chain": "increments", "input": {}})
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if api("/chain-runs/cross-rollout")["state"] == "waiting":
                break
            time.sleep(.03)
        claim = request(url, token, "PUT", "/claims/one")
        assert claim["revision"] == "good-" + tools[0], claim
        select("switch", "next", 1)
        request(url, token, "PUT", "/outcomes/one", {"result": {"n": 2}})
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            run = api("/chain-runs/cross-rollout")
            if run["state"] not in ("ready", "waiting"):
                break
            time.sleep(.03)
        assert run["state"] == "succeeded" and run["outcome"] == {"n": 3}, run
        pinned = api("/resolve/uses/good")["invocations"]
        assert len([r for r in pinned if r["invocation"].startswith("step-")]) == 2, pinned
        latest = call("new-call", tools[-1], "use", {"n": 4})
        assert latest["tool_set"] == "next" and latest["implementation"]["revision"] == "next-" + tools[-1]
        assert len(api("/resolve/uses/next")["configured"]) == 3
        # Removing and later restoring a member must advance its individual generation.
        call("smaller", "toolset.publish.v2", "author", {"name": "arithmetic", "members": [members[0]]})
        call("smaller-check", "toolset.validate.v2", "check", {"tool_set": "smaller"})
        select("reduce", "smaller", 2)
        assert len(api("/resolve/uses/smaller")["configured"]) == 1
        select("restore", "good", 3)
        restored = api("/resolve/uses/good")["configured"]
        assert len(restored) == 3 and all(b["generation"] == 4 for b in restored), restored
        from receiver import cycle, installed_member
        from urllib.error import HTTPError
        peer = "ascin.tool-peer"
        api("/jobs/remote-release", {"receiver":peer,"job_type":"ascin.tool-set-release.v1"})
        peer_token = secrets.token_hex(32)
        api("/receivers/"+peer+"/credential", {"token_sha256":hashlib.sha256(peer_token.encode()).hexdigest()})
        peer_url, database, mirror = api.url+"/receivers/"+peer, root/"peer.sqlite", root/"mirror"
        subprocess.run(["git","init","-q",mirror],check=True)
        def sync(version):
            commit = api("/invocations/"+version+"-source")["result"]["commit"]
            subprocess.run(["git","-C",mirror,"fetch","-q",repo,"refs/ascin/pins/"+commit],check=True)
        def bound():
            return request(peer_url,peer_token,"GET","/bindings/arithmetic")
        def local():
            return installed_member(mirror,database,"arithmetic",tools[-1],{"input":{"n":17},"sources":{},"artifacts":{}})
        def select_peer(ident, publication, gen):
            return select(ident,publication,gen,receiver=peer)["result"]["confirmation"]
        first = select_peer("peer-first","good",0)
        assert bound()["intended"]=="good" and bound()["confirmed"] is None
        sync("good")
        cycle(peer_url,peer_token,mirror,database)
        assert bound()["confirmed"]=="good" and local()=={"n":18}
        assert api("/invocations/"+first)["state"]=="succeeded"
        missing = select_peer("peer-offline","next",1)
        assert bound()["intended"]=="next" and bound()["confirmed"]=="good" and local()=={"n":18}
        cycle(peer_url,peer_token,mirror,database)
        assert api("/invocations/"+missing)["state"]=="failed" and bound()["confirmed"]=="good" and local()=={"n":18}
        sync("next")
        pending = select_peer("peer-retry","next",2)
        claim=request(peer_url,peer_token,"POST","/claim")
        try:
            request(peer_url,peer_token,"PUT","/outcomes/"+pending,{"attempt":claim["attempt"],"outcome":{"checked_sha256":{}}})
        except HTTPError as err:
            assert err.code==422,err
        else:
            raise AssertionError("partial proof was accepted")
        select("peer-racing","good",3,expected="failed",receiver=peer)
        cycle(peer_url,peer_token,mirror,database,defer=True)
        assert local()=={"n":19} and bound()["confirmed"]=="good"
        cycle(peer_url,peer_token,mirror,database)
        assert bound()["confirmed_generation"]==3 and bound()["confirmed"]=="next"
        assert api("/invocations/"+pending)["result"]["members_checked"]==3
        assert api("/tool-set-bindings/"+peer+"/arithmetic")==bound()
        assert api("/tool-set-bindings/"+RECEIVER+"/arithmetic")["confirmed"]=="good"
        import sqlite3
        with sqlite3.connect(database.resolve().as_uri()+"?mode=ro",uri=True) as local_db:
            attempt,raw=local_db.execute("SELECT attempt,outcome FROM deliveries WHERE id=?",[pending]).fetchone()
        replay=request(peer_url,peer_token,"PUT","/outcomes/"+pending,{"attempt":attempt,"outcome":json.loads(raw)})
        assert replay=={"id":pending,"state":"succeeded"}
        obsolete=select_peer("peer-superseded","good",3)
        latest=select_peer("peer-latest","smaller",4)
        assert api("/invocations/"+obsolete)["state"]=="failed"
        cycle(peer_url,peer_token,mirror,database)
        assert api("/invocations/"+latest)["state"]=="succeeded" and bound()["confirmed"]=="smaller"
        try:
            local()
        except ValueError as error:
            assert "outside the installed set" in str(error)
        else:
            raise AssertionError("removed member still serving")
        print("Remote receiver retained the offline set, rejected an incomplete mirror and replayed its durable installation receipt.")
        print("Three-tool validation rejected the incompatible group and preserved an in-flight chain across rollout.")


if __name__ == "__main__":
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="compositions-", dir=scratch) as tmp:
        exercise(Path(tmp))
