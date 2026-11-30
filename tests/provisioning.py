"""Run with the hub binary path. Add --live to use the host's signed-in Codex runtime."""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError

from git_pin import OPEN, PROJECT, hub

TASK = "Read README.md using the registered source tool and propose changing its only line from 'before' to 'after'."
INPUT = {"tool": "agent.provision.v1", "job": "maintenance",
         "input": {"role": "maintainer.v1", "instructions": TASK}}


def reject(code, callback):
    try:
        callback()
    except HTTPError as error:
        assert error.code == code, error.code
    else:
        raise AssertionError("unexpected admission")


def run(root, live=False):
    repo, state = root / "repo", root / "state"
    repo.mkdir()
    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()
    git("init", "-q", "-b", "main")
    (repo / "README.md").write_text("before\n")
    git("add", "README.md")
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "initial")
    base = git("rev-parse", "main")
    if not live:
        fake = Path(__file__).with_name("fake_codex.py").resolve()
        if os.name == "nt":
            launcher = root / "codex.cmd"
            launcher.write_text(f'@"{sys.executable}" "{fake}"\n')
        else:
            launcher = root / "codex"
            launcher.write_text("#!" + sys.executable + "\n" + fake.read_text())
            launcher.chmod(0o700)
        os.environ["ASCIN_CODEX_BIN"] = str(launcher)
    with hub(repo, state) as api:
        registry = api("/registry")
        role = next(r for r in registry["agent_roles"] if r["id"] == "maintainer.v1")
        assert registry["agent_profiles"] == [{"id":role["profile"],"model":role["model"],"effort":role["effort"]}]
        assert (role["model"],role["effort"]) == ("gpt-6.1-sol","medium")
        api("/jobs/old", OPEN)
        api("/jobs/maintenance", {**OPEN, "job_type": role["job_type"]})
        path = "/invocations/first"
        reject(403, lambda: api(path, {**INPUT, "job": "old"}))
        reject(403, lambda: api(path, {**INPUT, "input": {**INPUT["input"], "role": "absent"}}))
        reject(400, lambda: api(path, {**INPUT, "input": {**INPUT["input"], "model": "other"}}))
        reject(404, lambda: api("/assignments/first"))
        api(path, INPUT)
        api(path, INPUT)
        reject(409, lambda: api(path, {**INPUT, "input": {**INPUT["input"], "instructions":"different"}}))
        deadline = time.monotonic() + 320
        while time.monotonic() < deadline:
            record = api("/assignments/first")
            if record["state"] not in ("queued","running"):
                break
            time.sleep(.1)
        print(json.dumps({k:record[k] for k in ("state","session","reported_model","reported_effort","result","detail","calls")}), flush=True)
        assert record["state"] == "succeeded", record["detail"]
        assert record["settings"] == role and record["session"]
        assert (record["reported_model"],record["reported_effort"]) == (role["model"],role["effort"])
        result = record["result"]
        assert result["candidate"] in record["calls"]
        assert {api("/invocations/"+i)["tool"] for i in record["calls"]} == {"source.read.v1","source.apply.v1"}
        assert git("show", result["commit"] + ":README.md") == "after"
        assert git("rev-parse","main") == base and (repo/"README.md").read_text() == "before\n"
        assert api("/jobs/test", {**OPEN,"candidate":result["candidate"]})["source_commits"]["coordination-source"] == result["commit"]
    with hub(repo,state) as api:
        assert api("/assignments/first") == record
        assert api(path,INPUT)["result"] == result


if __name__ == "__main__":
    scratch = PROJECT / ".ascin" / "scratch"
    scratch.mkdir(parents=True,exist_ok=True)
    if "--live" in sys.argv:
        run(Path(tempfile.mkdtemp(prefix="live-maintainer-",dir=scratch)), live=True)
    else:
        with tempfile.TemporaryDirectory(prefix="agent-provision-",dir=scratch) as tmp:
            run(Path(tmp))
