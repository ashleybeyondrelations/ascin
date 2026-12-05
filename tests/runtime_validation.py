"""Real Core proves fenced startup and clean signed-kit bootstrap/restart."""
from contextlib import contextmanager
import json
import hashlib
import os
from pathlib import Path
import select
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from urllib.parse import urlparse

PROJECT = Path(__file__).resolve().parents[1]
BINARY = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else PROJECT/"target/debug/ascin"
sys.path.insert(0, str(PROJECT/"src"))
sys.path.insert(0, str(PROJECT/"flow"))
import runtime_data as data
import runtime_recovery as recovery
from ascin_flow import Client
from enroll import enroll
import originating_thread as thread
import provisioner_wake as provisioner
import runtime_maintenance


@contextmanager
def core(repo, state, **environment):
    env = dict(os.environ, ASCIN_TOKEN="fixture-owner-token", ASCIN_PORT="0")
    env.pop("ASCIN_HOST_ROOT", None)
    env.pop("ASCIN_RUNTIME_VALIDATE", None)
    env.update(environment)
    with subprocess.Popen([str(BINARY), str(repo), str(state)], env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            assert select.select([process.stdout], [], [], 12)[0], "Core startup timed out"
            base = process.stdout.readline().strip()
            assert base.startswith("http://127.0.0.1:"), process.stderr.read(4096)
            def api(path, body=None, token="fixture-owner-token"):
                req = Request(base+path, method="GET" if body is None else "PUT",
                    headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"},
                    data=None if body is None else json.dumps(body).encode())
                with urlopen(req, timeout=5) as response:
                    return None if response.status == 204 else json.load(response)
            api.url = base
            yield api
            assert process.poll() is None, "Core exited during validation"
        finally:
            process.terminate()
            process.wait(timeout=8)


def repository(path):
    subprocess.run(["git", "init", "-q", "--initial-branch=main", str(path)], check=True)
    subprocess.run(["git", "-C", str(path), "-c", "user.name=Fixture", "-c", "user.email=fixture@localhost",
        "-c", "commit.gpgsign=false", "commit", "-qm", "Source", "--allow-empty"], check=True)


def check():
    with tempfile.TemporaryDirectory(prefix="ascin-runtime-validation-") as temporary:
        root = Path(temporary)
        repo, state = root/"source", root/"state"
        repository(repo)
        keys = root/"keys"
        route = json.loads((PROJECT/"flow/maintenance.json").read_text())
        relay_token = "fixture-relay-receiver-credential-over-32-bytes"
        worker_token = "fixture-existing-worker-private-credential"
        relay_digest = hashlib.sha256(relay_token.encode()).hexdigest()
        with core(repo, state) as api:
            assert not api("/hub")["validation_only"]
            api("/jobs/fixture", {"receiver":"ascin.coordination", "job_type":"ascin.maintenance.v1"})
            enroll(api.url, keys, route, thread_relay_digest=relay_digest, provisioner_wake=True,
                   admin=Client(api.url, "fixture-owner-token"))
        with sqlite3.connect(state/"coordination.sqlite") as db:
            # Seed an existing enrolled worker to isolate preservation/auth from
            # publication setup. Presence is authenticated by the actual Core API.
            db.execute("INSERT INTO worker_pools VALUES('ascin.coordination','coordination.check.v1')")
            db.execute("INSERT INTO workers(id,receiver,tool,token_sha256,slots) VALUES('recovery-worker','ascin.coordination','coordination.check.v1',?,1)",
                       (hashlib.sha256(worker_token.encode()).hexdigest(),))
            db.execute("INSERT INTO calls(id,tool,job,state,input) VALUES('queued-probe','coordination.check.v1','fixture','queued','null')")
            db.execute("INSERT INTO calls(id,tool,job,state,input) VALUES('running-probe','coordination.check.v1','fixture','running','null')")
            db.commit()
        for mode in ("environment", "host-journal"):
            config = {"ASCIN_RUNTIME_VALIDATE":"1"}
            if mode == "host-journal":
                host = root/"host"
                host.mkdir()
                (host/"data-maintenance.json").write_text(data.encode({"phase":"installed","files":[{"path":str(state/"coordination.sqlite")}]}))
                config = {"ASCIN_HOST_ROOT":str(host)}
            with core(repo, state, **config) as api:
                assert api("/hub")["validation_only"] is True
                if mode == "host-journal":
                    # The launcher label differs from Core's stable DB identity
                    # on real hosts. Maintenance must validate the latter.
                    datasets = host/"datasets"
                    datasets.mkdir()
                    (datasets/"fixture").symlink_to(state, target_is_directory=True)
                    (host/"host.json").write_text(data.encode({"port":urlparse(api.url).port,
                        "hub_id":"independent-launcher-host-label"}))
                    (host/"service.token").write_text("fixture-owner-token")
                    identity = api("/hub")
                    verified = runtime_maintenance.health(host, {"dataset_id":"fixture",
                        "generation":identity["generation"],"release_id":identity["release"]})
                    assert verified["hub"] == identity["hub"]
                assert api("/tools") and api("/registry")
                try:
                    api("/jobs/forbidden", {"receiver":"ascin.coordination", "job_type":"ascin.maintenance.v1"})
                except HTTPError as error:
                    assert error.code == 503
                else:
                    raise AssertionError("validation admitted a write")
                time.sleep(.2)
                assert api("/invocations/queued-probe")["state"] == "queued"
                assert api("/invocations/running-probe")["state"] == "running"
            with sqlite3.connect(state/"coordination.sqlite") as db:
                assert list(db.execute("SELECT id,state FROM calls WHERE id IN ('queued-probe','running-probe') ORDER BY id")) == [("queued-probe","queued"),("running-probe","running")]
        # Explicitly cancel fixture work, then prove the complete source schema
        # reconstructs from a signed small kit without old jobs/stage databases.
        with sqlite3.connect(state/"coordination.sqlite") as db:
            db.execute("UPDATE calls SET state='cancelled' WHERE id IN ('queued-probe','running-probe')")
            db.execute("INSERT INTO cancelled_jobs VALUES('fixture','operator')")
            db.commit()
        preview = data.preview(state/"coordination.sqlite", mode="runtime", source=repo)
        assert not preview["holds"], preview["holds"]
        candidate = root/"candidate"
        data.build(state/"coordination.sqlite", None, candidate, mode="runtime", source=repo, expected_preview=preview["preview_sha256"])
        data.validate(candidate)
        private, public = root/"approval.key", root/"approval.pub"
        subprocess.run(["openssl","genpkey","-algorithm","ED25519","-out",str(private)], check=True, capture_output=True)
        private.chmod(0o600)
        subprocess.run(["openssl","pkey","-in",str(private),"-pubout","-out",str(public)], check=True, capture_output=True)
        kit, restored = root/"kit", root/"restored"
        recovery.export(candidate, kit, signing_key=private, source=repo,
                        private_files={path.name:path for path in keys.iterdir() if path.is_file()})
        recovery.restore(kit, restored, trusted_public_key=public, source=repo)
        with core(repo, restored) as api:
            assert not api("/hub")["validation_only"]
            assert api("/tools") and api("/registry")
            api("/workers/recovery-worker/presence", {"revisions":[]}, token=worker_token)
            try:
                api("/workers/recovery-worker/presence", {"revisions":[]}, token="wrong-worker-token")
            except HTTPError as error:
                assert error.code == 403
            else:
                raise AssertionError("compaction weakened the existing worker credential scope")
            # Source-owned enrollment is idempotent after runtime reset, including
            # its content-addressed registration receipts and scoped credentials.
            enroll(api.url, restored, route, thread_relay_digest=relay_digest, provisioner_wake=True,
                   admin=Client(api.url, "fixture-owner-token"))
            delivery = (restored/thread.DELIVERY).read_text().strip()
            wake = (restored/provisioner.DISPATCHER).read_text().strip()
            assert api("/jobs/"+thread.JOB, token=delivery)["id"] == thread.JOB
            assert api("/jobs/"+provisioner.JOB, token=wake)["id"] == provisioner.JOB
            receiver = Client(api.url+"/receivers/"+thread.RECEIVER, relay_token)
            receiver.call("PUT", "/connectors/1/health", {"connected":True,"reported_site":thread.SITE})
            binding = next(row for row in receiver.call("GET", "/connectors") if row["revision"] == 1)
            api("/connectors/"+thread.RECEIVER+"/1/select", {"expected_serving":binding["serving"]})
            receipt = api("/invocations/after-reset-wake", {"job":provisioner.JOB,"tool":provisioner.TOOL,
                "input":{"request_id":"recovery-probe","threads":["01a22786-1f6f-7b70-a312-8ac630d0390c"]}}, token=wake)
            assert receipt["state"] == "remote-queued"
            enrollment = {name:"recovery-fixture" for name in thread.ENROLLMENT_FIELDS}
            callback = api("/invocations/after-reset-callback", {"job":thread.JOB,"tool":thread.TOOL,
                "input":{"issue":"callback-case","notice":"recovery-notice","enrollment":enrollment}}, token=delivery)
            assert callback["state"] == "remote-queued"
            api("/jobs/fresh-after-recovery", {"receiver":"ascin.coordination", "job_type":"ascin.maintenance.v1"})
            try:
                api("/invocations/fresh-id-for-retired-job", {"job":"fixture", "tool":"coordination.check.v1"})
            except HTTPError as error:
                assert error.code == 410
            else:
                raise AssertionError("a new invocation revived retired job authority")
            try:
                api("/jobs/fixture", {"receiver":"ascin.coordination", "job_type":"ascin.maintenance.v1"})
            except HTTPError as error:
                assert error.code in (409, 422)
            else:
                raise AssertionError("an expired job identity could be recreated")
            try:
                api("/invocations/queued-probe")
            except HTTPError as error:
                assert error.code == 410
            else:
                raise AssertionError("retired invocation lacked explicit expired behavior")
            try:
                api("/tools", token="wrong-owner-token")
            except HTTPError as error:
                assert error.code == 401
            else:
                raise AssertionError("recovery weakened authentication")
        with core(repo, restored) as api:
            assert api("/jobs/fresh-after-recovery")["id"] == "fresh-after-recovery"
    print("Fenced validation, clean full-schema signed bootstrap, admission and restart passed")


if __name__ == "__main__":
    check()
