"""Boot the staged coordinator and exercise its public API on disposable state."""
import http.client
import json
import os
from pathlib import Path
import secrets
import selectors
import signal
import sqlite3
import subprocess
import sys
import time
from urllib.parse import urlsplit


def git(repository, *args):
    return subprocess.check_output(["git", *args], cwd=repository, timeout=5, text=True).strip()


def smoke(binary, expected_schema):
    repo, state = Path("repository").resolve(), Path("state").resolve()
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    (repo / "README.md").write_text("release smoke fixture\n", encoding="utf-8")
    git(repo, "add", "README.md")
    git(repo, "-c", "user.name=ascin smoke", "-c", "user.email=smoke@localhost", "commit", "-qm", "fixture")
    commit = git(repo, "rev-parse", "HEAD")
    token = secrets.token_hex(32)
    env = dict(os.environ, ASCIN_TOKEN=token, ASCIN_PORT="0", ASCIN_RELEASE_SMOKE="1")
    with subprocess.Popen([binary, repo, state], env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, start_new_session=True) as candidate:
        try:
            with selectors.DefaultSelector() as ready:
                ready.register(candidate.stdout, selectors.EVENT_READ)
                if not ready.select(timeout=10):
                    raise TimeoutError("candidate did not listen within 10 seconds")
            url = candidate.stdout.readline(512).decode().strip()
            address = urlsplit(url)
            if address.scheme != "http" or address.hostname != "127.0.0.1" or not address.port or address.path:
                raise RuntimeError("candidate did not report a loopback listener")
            def call(path, body=None):
                connection = http.client.HTTPConnection("127.0.0.1", address.port, timeout=2)
                try:
                    connection.request("GET" if body is None else "PUT", path,
                                       body=None if body is None else json.dumps(body),
                                       headers={"Authorization": "Bearer " + token,
                                                "Content-Type": "application/json"})
                    response = connection.getresponse()
                    if response.status not in (200, 202):
                        raise RuntimeError(f"{path} returned HTTP {response.status}")
                    return json.loads(response.read(1024 * 1024))
                finally:
                    connection.close()

            with sqlite3.connect((state / "coordination.sqlite").as_uri() + "?mode=ro", uri=True) as db:
                schema, = db.execute("PRAGMA user_version").fetchone()
            if schema < 1 or (expected_schema is not None and schema != expected_schema):
                raise RuntimeError(f"fresh database schema {schema} differs from declared {expected_schema}")
            call("/jobs/smoke", {"receiver": "ascin.coordination", "job_type": "ascin.maintenance.v2"})
            route = "/invocations/smoke-read"
            receipt = call(route, {"job": "smoke", "tool": "source.read.v1", "input": {"path": "README.md"}})
            end = time.monotonic() + 10
            while receipt["state"] in ("running", "queued") and time.monotonic() < end:
                time.sleep(.05)
                receipt = call(route)
            expected = {"commit": commit, "path": "README.md", "content": "release smoke fixture\n"}
            if receipt["state"] != "succeeded" or receipt.get("result") != expected:
                raise RuntimeError(f"unexpected smoke receipt: {receipt}")
            result = {"schema_version": schema, "receipt": receipt}
            if expected_schema is None:
                hub = call("/hub")
                if hub["schema_version"] != schema:
                    raise RuntimeError("serving schema differs from the initialized database")
                result["migration_catalog"] = hub.get("migration_catalog")
            print(json.dumps(result))
        finally:
            try:
                os.killpg(candidate.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def expired(signum, frame):
    raise TimeoutError("release smoke check exceeded its deadline")


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(35)
    smoke(sys.argv[1], None if sys.argv[2] == "discover" else int(sys.argv[2]))
