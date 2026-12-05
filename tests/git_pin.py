"""Exercise source pinning through the same HTTP API as an external or managed caller."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from urllib.error import HTTPError
from urllib.request import Request, urlopen

PROJECT = Path(__file__).resolve().parents[1]
HUB = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else PROJECT / "target" / "debug" / ("ascin.exe" if os.name == "nt" else "ascin")
OPEN = {"receiver": "ascin.coordination", "job_type": "ascin.maintenance.v1"}


def fixture_repository(path):
    """Provide a local main branch even when the release checkout is detached."""
    subprocess.run(["git", "init", "--quiet", "--initial-branch=main", path], check=True)
    subprocess.run(["git", "-C", path, "-c", "user.name=Fixture", "-c", "user.email=fixture@localhost",
                    "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false",
                    "commit", "--quiet", "--allow-empty", "-m", "Fixture"], check=True)
    return path


@contextmanager
def hub(repo, state, *, operator_token=None):
    token = operator_token or secrets.token_hex(32)
    env = dict(os.environ, ASCIN_TOKEN=token, ASCIN_PORT="0", CARGO_NET_OFFLINE="true")
    with subprocess.Popen([HUB, repo, state], stdout=subprocess.PIPE, text=True, env=env) as process:
        try:
            url = process.stdout.readline().strip()
            assert url.startswith("http://127.0.0.1:"), "coordinator failed to start"

            def api(path, payload=None):
                req = Request(url + path, method="GET" if payload is None else "PUT",
                              headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                              data=None if payload is None else json.dumps(payload).encode())
                with urlopen(req, timeout=10) as response:
                    return None if response.status == 204 else json.load(response)
            def delete(path):
                req=Request(url+path,method="DELETE",headers={"Authorization":"Bearer "+token})
                with urlopen(req,timeout=10) as response: return response.status
            api.delete=delete
            api.url = url
            yield api
        finally:
            process.terminate()
            process.wait(timeout=10)


def invoke(api, job, operation, state):
    invocation = job["id"] + "-" + operation
    path = "/invocations/" + invocation
    receipt = api(path, {"job": job["id"], "tool": "coordination." + operation + ".v1"})
    deadline = time.monotonic() + 120
    while receipt["state"] in ("queued", "running"):
        if time.monotonic() > deadline:
            raise RuntimeError(f"{invocation} timed out")
        time.sleep(0.1)
        receipt = api(path)
    assert receipt["job"] == job, receipt
    if receipt["state"] != "succeeded":
        raise AssertionError((receipt, (state / "logs" / f"call-{invocation}.log").read_text()))
    return receipt


def authoring_regression(repo, state, git):
    import difflib
    author_type = {**OPEN, "job_type": "ascin.maintenance.v2"}
    path = "src/main.rs"

    def tool(api, name, tool_id, inputs, success=True):
        payload = {"job": "author", "tool": tool_id, "input": inputs}
        route = "/invocations/" + name
        result = api(route, payload)
        deadline = time.monotonic() + 30
        while result["state"] in ("queued", "running") and time.monotonic() < deadline:
            time.sleep(0.05)
            result = api(route)
        assert result["state"] == ("succeeded" if success else "failed"), result
        assert api(route, payload) == result
        return result.get("result")

    def rejected(code, callback):
        try:
            callback()
        except HTTPError as error:
            assert error.code == code, error.read()
        else:
            raise AssertionError("unexpected acceptance")

    with hub(repo, state) as api:
        author = api("/jobs/author", author_type)
        base = author["source_commits"]["coordination-source"]
        assert path in tool(api,"listing","source.read.v1",{})["files"]
        source = tool(api,"reading","source.read.v1",{"path":path})["content"]
        assert source == 'fn main() { println!("advanced"); }\n'
        new = source.replace("advanced","candidate")
        patch = "".join(difflib.unified_diff(source.splitlines(True),new.splitlines(True),
                                             fromfile="a/"+path,tofile="b/"+path))
        proposal = tool(api,"proposal","source.apply.v1",{"base":base,"patch":patch})
        assert proposal["base"] == base and "+fn main()" in proposal["diff"]
        assert git("rev-parse", "refs/heads/main") == base
        assert git("rev-parse", proposal["commit"]+"^") == base
        tool(api,"wrong-base","source.apply.v1",{"base":"stale","patch":patch},False)
        tool(api,"bad-patch","source.apply.v1",{"base":base,"patch":"invalid"},False)
        tool(api,"private-path","source.read.v1",{"path":"../.git/config"},False)
        rejected(409,lambda:api("/invocations/reading",{"job":"author","tool":"source.read.v1","input":{}}))
        rejected(403,lambda:api("/invocations/old-grant",{"job":"first","tool":"source.apply.v1","input":{}}))
        rejected(403,lambda:api("/jobs/bad-ref",{**OPEN,"candidate":base}))
        assert api("/jobs/author",author_type) == author

    with hub(repo,state) as api:
        tester = api("/jobs/tester",{**OPEN,"candidate":"proposal"})
        assert tester["source_commits"]["coordination-source"] == proposal["commit"]
        rejected(409,lambda:api("/jobs/tester",OPEN))
        invoke(api,tester,"check",state)
        receipt = invoke(api,tester,"build",state)
        executable = repo.parent / ("accepted-test.exe" if os.name=="nt" else "accepted-test")
        os.link(state/"artifacts"/receipt["artifact_sha256"],executable)
        assert subprocess.check_output([executable],text=True).strip() == "candidate"
        assert api("/jobs/author") == author


def exercise(root):
    repo = root / "source checkout"
    state = root / "state"
    (repo / "src").mkdir(parents=True)

    def git(*args):
        return subprocess.check_output(["git", "-c", "user.name=ascin test",
            "-c", "user.email=test@localhost", "-c", "commit.gpgsign=false", *args],
            cwd=repo, text=True).strip()

    git("init", "--quiet", "--initial-branch=main")
    (repo / "Cargo.toml").write_text('[package]\nname="ascin"\nversion="0.1.0"\nedition="2021"\n')
    program = repo / "src" / "main.rs"
    program.write_text('fn main() { println!("baseline"); }\n')
    subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=repo, check=True)
    with hub(repo, state) as api:
        try:
            api("/jobs/first", OPEN)
        except HTTPError as error:
            assert error.code == 409
        else:
            raise AssertionError("an unborn branch was accepted")
        git("add", "Cargo.toml", "Cargo.lock", "src/main.rs")
        git("commit", "--quiet", "-m", "Baseline")
        first = api("/jobs/first", OPEN)
        assert first["source_commits"] == {"coordination-source": git("rev-parse", "HEAD")}
        assert "start_here" not in first
        hint_open = {**OPEN, "job_type": "ascin.build-release.v1"}
        hint_job = api("/jobs/hint-scope", hint_open)
        hint = {"source_set": hint_job["source_set"], "role": "coordination-source",
                "commit": first["source_commits"]["coordination-source"], "path": "src/main.rs",
                "start_line": 1, "end_line": 1, "reason": "Read first"}
        second_hint = {**hint, "reason": "Read second"}
        request = {**hint_open, "start_here": [hint, second_hint]}
        hinted = api("/jobs/hinted", request)
        assert hinted["start_here"] == [hint, second_hint]
        assert api("/jobs/hinted") == hinted
        for change, status in (({"commit": "0" * 40}, 400), ({"start_line": 0}, 400),
                               ({"end_line": 2}, 400), ({"path": "../Cargo.toml"}, 400),
                               ({"source_set": "foreign-source"}, 403)):
            try:
                api("/jobs/invalid-hint", {**hint_open, "start_here": [{**hint, **change}]})
            except HTTPError as error:
                assert error.code == status
            else:
                raise AssertionError(f"invalid starting hint was accepted: {change}")
        assert "start_here" not in api("/jobs/invalid-hint", hint_open)
        program.write_text('fn main() { println!("advanced"); }\n')
        git("commit", "--quiet", "-am", "Advance the fixture branch")
        second = api("/jobs/second", OPEN)
        assert second["source_commits"] == {"coordination-source": git("rev-parse", "HEAD")}
        assert second["source_commits"] != first["source_commits"]
        program.write_text('compile_error!("the live checkout must never be compiled");\n')
    with hub(repo, state) as api:
        assert api("/jobs/first", OPEN) == first
        assert api("/jobs/hinted", request) == hinted
        assert api("/jobs/hinted") == hinted
        try:
            api("/jobs/hinted", {**request, "start_here": [second_hint, hint]})
        except HTTPError as error:
            assert error.code == 409
        else:
            raise AssertionError("a changed starting-hint retry was accepted")
        for job, expected in [(first, "baseline"), (second, "advanced")]:
            invoke(api, job, "check", state)
            receipt = invoke(api, job, "build", state)
            artifact = state / "artifacts" / receipt["artifact_sha256"]
            assert hashlib.sha256(artifact.read_bytes()).hexdigest() == artifact.name
            # Use the platform executable suffix when launching the content-addressed artifact.
            binary = root / (job["id"] + (".exe" if os.name == "nt" else ""))
            os.link(artifact, binary)
            assert subprocess.check_output([binary], text=True).strip() == expected
            print(job["id"], job["source_commits"]["coordination-source"], expected)
    authoring_regression(repo, state, git)
    assert 'compile_error!' in program.read_text()


if __name__ == "__main__":
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="git-pin-", dir=scratch) as directory:
        exercise(Path(directory))
