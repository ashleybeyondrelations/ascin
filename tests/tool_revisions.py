"""Verify signed selection and durable pins across concurrent calls."""
from contextlib import closing
import difflib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

from git_pin import PROJECT, hub

TOOL = "probe.echo.v1"
RECEIVER = "ascin.coordination"


def wait(api, invocation, expected=None):
    path = "/invocations/" + invocation
    deadline = time.monotonic() + 22
    while time.monotonic() < deadline:
        receipt = api(path)
        if expected and receipt["state"] == expected:
            return receipt
        if receipt["state"] not in ("queued", "running"):
            if expected is None:
                return receipt
            raise AssertionError(receipt)
        time.sleep(.04)
    raise AssertionError(f"timed out waiting for {invocation}")


def exercise(repo, state, stage, source=None):
    suffix = secrets.token_hex(4)
    private, public = stage / "signing.pem", stage / "approval.pub"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", private], check=True)
    subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", public], check=True)
    os.environ["ASCIN_TOOL_APPROVAL_KEY"] = str(public)

    if "--live-consumer" not in sys.argv:
        provider = stage / "offline-codex"
        provider.write_text("#!" + sys.executable + "\n" + (PROJECT / "tests/fake_codex.py").read_text())
        provider.chmod(0o700)
        os.environ["ASCIN_CODEX_BIN"] = str(provider)

    with hub(repo, state) as api:
        def open_job(job_type):
            return api("/jobs/"+secrets.token_hex(8), {"receiver":RECEIVER,"job_type":job_type})
        author = open_job("ascin.maintenance.v2")
        publisher, tester = open_job("ascin.tool-release.v1"), open_job("ascin.tool-release.v1")
        caller = open_job("ascin.probe.v1")
        binding = "/tool-bindings/" + RECEIVER

        def submit(ident, tool, job, data):
            return api("/invocations/" + ident, {"tool":tool,"job":job["id"],"input":data})
        def call(ident, tool, job, data, status="succeeded"):
            submit(ident,tool,job,data)
            return wait(api,ident,status)

        if source is None:
            script = (PROJECT / "examples/revision_probe.py").read_text()
            pin = author["source_commits"]["coordination-source"]
            source = []
            for number in (1,2):
                candidate = "source-" + str(number)
                body = script.replace('"revision": 2', f'"revision": {number}')
                patch = "".join(difflib.unified_diff([],body.splitlines(True),
                     fromfile="/dev/null",tofile="b/examples/revision_probe.py"))
                r = call(candidate,"source.apply.v1",author,{"base":pin,"patch":patch})
                source.append((candidate,r["result"]["commit"]))
        first, second = [f"revision-{i}-{suffix}" for i in (1,2)]
        for ident, (candidate, commit) in zip((first, second), source, strict=True):
            result = call(ident,"tool.publish.v1",publisher,{"tool":TOOL,"candidate":candidate})
            assert result["result"]["commit"] == commit
            assert api("/tool-revisions/"+ident)["validations"] == []
        assert api(binding) == []
        try:
            submit("unselected",TOOL,caller,{"text":"unselected"})
        except HTTPError as error:
            assert error.code == 503
        else:
            raise AssertionError("an unselected implementation ran")

        def activation(ident, revision, generation, tamper=False):
            commit = api("/tool-revisions/"+revision)["implementation"]["commit"]
            doc={"action":"tool.activate.v1","invocation":ident,"receiver":RECEIVER,"tool":TOOL,
                 "revision":revision,"commit":commit,"expected_generation":generation}
            body, signature=stage/"request.json",stage/"request.sig"
            body.write_bytes(json.dumps(doc,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode())
            subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",private,"-in",body,
                            "-out",signature],check=True)
            contents=signature.read_bytes().hex()
            if tamper:
                contents=("0" if contents[0]!="0" else "1")+contents[1:]
            return {"revision":revision,"expected_generation":generation,"signature":contents}

        denied=call("unvalidated","tool.activate.v1",publisher,activation("unvalidated",second,0),"failed")
        assert "no successful validation" in denied["detail"]
        call("same-job","tool.validate.v1",publisher,{"revision":second,"expected_revision":2},"failed")
        for ident,number in ((first,1),(second,2)):
            validation = call("validate-"+str(number),"tool.validate.v1",tester,
                              {"revision":ident,"expected_revision":number})
            assert api("/tool-revisions/"+ident)["validations"] == [validation["id"]]
        denied=call("bad-signature","tool.activate.v1",publisher,
                    activation("bad-signature",first,0,tamper=True),"failed")
        assert "signature is invalid" in denied["detail"]
        activate_old=call("serve-one","tool.activate.v1",publisher,activation("serve-one",first,0))
        assert activate_old["result"]["generation"] == 1

        held={"text":"held","hold_ms":7000}
        submit("held",TOOL,caller,held)
        wait(api,"held","running")
        submit("shorter",TOOL,caller,{"text":"shorter","hold_ms":3200})
        wait(api,"shorter","running")
        queued=submit("queued-before",TOOL,caller,{"text":"queued"})
        assert queued["state"] == "queued" and queued["implementation"]["revision"] == first
        switched=call("serve-two","tool.activate.v1",publisher,activation("serve-two",second,1))
        assert switched["result"]["previous_revision"] == first
        assert wait(api,"queued-before","queued")["implementation"]["revision"] == first
        fresh=open_job("ascin.probe.v1")
        assert api(binding)[0]["revision"] == second
        after=call("new-call",TOOL,fresh,{"text":"fresh"})
        assert after["result"] == {"text":"fresh","revision":2}
        assert after["implementation"] == {"revision":second,"commit":source[1][1]}
        assert api("/invocations/held")["state"] == "running"
        assert wait(api,"queued-before","succeeded")["result"]["revision"] == 1
        stale=call("stale","tool.activate.v1",publisher,activation("stale",first,1),"failed")
        assert "stale" in stale["detail"]
        before=wait(api,"held","succeeded")
        assert before["result"] == {"text":"held","revision":1}
        assert submit("held",TOOL,caller,held) == before
        consumer = open_job("ascin.consumer.v1")
        submit("fresh-consumer","agent.provision.v1",consumer,{"role":"consumer.v1",
               "instructions":"Use your registered echo tool with text managed-consumer."})
        deadline = time.monotonic() + 320
        while api("/assignments/fresh-consumer")["state"] in ("queued","running") and time.monotonic() < deadline:
            time.sleep(.1)
        managed = api("/assignments/fresh-consumer")
        assert managed["state"] == "succeeded", managed
        used = api("/invocations/" + managed["result"]["invocation"])
        assert used["result"] == {"text":"managed-consumer","revision":2} and used["implementation"]["revision"] == second
        call("switch-back","tool.activate.v1",publisher,activation("switch-back",first,2))
        assert call("after-rollback",TOOL,caller,{"text":"after"})["implementation"]["revision"] == first
        selected=api(binding)
    with hub(repo,state) as api:
        assert api(binding) == selected
        assert api("/invocations/held") == before
        assert api("/invocations/new-call") == after
    private.unlink()
    print(json.dumps({"active":selected[0],"queued_pin":queued["implementation"],"held":before["result"],
                      "new":after["result"],"verified_restart":True}),flush=True)


def main():
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True,exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="tool-revision-",dir=scratch)) if "--managed" in sys.argv else None
    if root is not None:
        # The caller supplies the project-local receipt from a real managed author.
        source_repo = Path(sys.argv[sys.argv.index("--managed")+1]).resolve()
        proof = json.loads((source_repo/".ascin/scratch/tool-rollout/maintainer-result.json").read_text())
        state = root / "state"
        state.mkdir()
        with closing(sqlite3.connect((Path(proof["state"])/"coordination.sqlite").as_uri()+"?mode=ro",uri=True)) as original, closing(sqlite3.connect(state/"coordination.sqlite")) as copy:
            original.backup(copy)
        author = proof["assignment"]["result"]
        exercise(source_repo,state,root,[(proof["baseline_receipt"],proof["baseline"]),
                                        (author["candidate"],author["commit"])])
    else:
        with tempfile.TemporaryDirectory(prefix="tool-revision-",dir=scratch) as directory:
            root = Path(directory)
            repo = root/"repo"
            (repo/"examples").mkdir(parents=True)
            subprocess.run(["git","init","-qb","main",repo],check=True)
            subprocess.run(["git","-C",repo,"-c","user.name=Fixture","-c","user.email=fixture@example.invalid",
                            "-c","commit.gpgsign=false","commit","--allow-empty","-qm","initial"],check=True)
            exercise(repo,root/"state",root)


if __name__ == "__main__":
    main()
