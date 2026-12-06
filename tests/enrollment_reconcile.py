"""Verify packaged, replayable migration enrollment against an isolated Core."""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from git_pin import PROJECT, HUB
sys.path.insert(0, str(PROJECT/"flow"))
from ascin_flow import Client, encode
from enroll import reconcile_profile, ROLES
from native_release import invoke
from runtime_install import package, verify, Installer, atomic_record


def exercise(root):
    repo = root/"source"
    repo.mkdir()
    shutil.copytree(PROJECT/"flow", repo/"flow", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(PROJECT/"utilities", repo/"utilities", ignore=shutil.ignore_patterns("__pycache__"))
    (repo/"examples").mkdir()
    for name in ("maintenance-profiles.json", "maintenance-role-briefs.json"):
        shutil.copy(PROJECT/"examples"/name, repo/"examples"/name)
    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()
    git("init", "-qb", "main")
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "add", ".")
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
    component = package(repo, git("rev-parse", "HEAD"), root/"versions")
    runtime = root/"versions"/component["sha256"]
    manifest = verify(runtime, component["sha256"])
    for name in ("maintenance-profiles.json", "maintenance-role-briefs.json"):
        assert name in manifest["files"]
    # An installer-bearing source revision cannot silently omit its catalogs.
    git("rm", "examples/maintenance-role-briefs.json")
    git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "missing catalog")
    try:
        package(repo, git("rev-parse", "HEAD"), root/"versions")
    except ValueError as error:
        assert "both tracked catalogs" in str(error)
    else:
        raise AssertionError("installer package accepted a missing enrollment catalog")
    # Run the packaged entry point, with no examples directory beside its runtime.
    import os
    import secrets
    from contextlib import ExitStack
    with ExitStack() as stack:
        token = secrets.token_hex(32)
        child = stack.enter_context(subprocess.Popen([HUB,repo,root/"state"],
            env=dict(os.environ, ASCIN_TOKEN=token, ASCIN_PORT="0"), stdout=subprocess.PIPE, text=True))
        stack.callback(child.terminate)
        url = child.stdout.readline().strip()
        admin = Client(url, token)
        admin.call("PUT", "/connectors/fixture-native/1", {"endpoint":"https://fixture.invalid",
                   "credential_ref":"fixture", "expected_site":"fixture-native"})
        profiles = json.loads((runtime/"maintenance-profiles.json").read_text())
        admin.call("PUT","/jobs/operator-enrollment",{"receiver":"ascin.coordination","job_type":"ascin.development.v1"})
        for item in profiles:
            legacy = "enroll-"+hashlib.sha256(encode(item).encode()).hexdigest()[:32]
            invoke(admin,legacy,"operator-enrollment","registry.register.v1",item)
        route = json.loads((runtime/"patch-maintenance.json").read_text())
        acceptor = next(node for node in route["steps"].values() if node.get("role") == "production-acceptor.flow.v1")
        profile_id, actions = ROLES["Acceptor"]
        prior_role = {"kind":"scoped-role","id":acceptor["role"],"definition":{
            "name":"Production-Acceptor","purpose":acceptor["instruction"],
            "handoff":"Record a case.report with your outcome and settled evidence receipt IDs.",
            "job_type":"ascin.case.v1","source_set":"ascin.build-sources.v3","receiver":"ascin.coordination",
            "profile":profile_id,"completion":"case.report.v1",
            "actions":list(dict.fromkeys([*actions,"receipt.inspect.v1","case.report.v1"]))}}
        invoke(admin,"operator-existing-acceptor","operator-enrollment","registry.register.v1",prior_role)
        profile = root/"profile.json"
        profile.write_text(json.dumps({"native_receiver":"fixture-native", "automatic_disposable":True}))
        keys = root/"keys"
        command = [sys.executable, runtime/"enroll.py", url, keys, "--definition",
                   runtime/"patch-maintenance.json", "--profile", profile]
        env = dict(os.environ, ASCIN_TOKEN=token)
        subprocess.run(command, env=env, check=True, text=True)
        scoped = "enroll-"+hashlib.sha256(encode(["flow-registration",item]).encode()).hexdigest()[:32]
        assert admin.call("GET","/invocations/"+scoped)["state"] == "succeeded"
        assert admin.call("GET","/invocations/"+legacy)["job"]["id"] == "operator-enrollment"
        same_role = next(role for role in admin.call("GET","/registry")["agent_roles"] if role["id"] == acceptor["role"])
        assert same_role["purpose"] == acceptor["instruction"]
        installer_root = root/"installer"
        installer_root.mkdir()
        (installer_root/"versions").mkdir()
        (installer_root/"launch.py").write_text("# prior flat-package bootstrap\n")
        shutil.copytree(runtime, installer_root/"versions"/component["sha256"])
        (installer_root/"current").symlink_to(installer_root/"versions"/component["sha256"])
        token_file = root/"control.token"
        token_file.write_text(token)
        token_file.chmod(0o600)
        atomic_record(installer_root/"enrollment.json", {"core":url,"token_file":str(token_file),
            "credentials":str(keys),"profile":json.loads(profile.read_text()),"definition":"patch-maintenance.json"})
        (installer_root/"enrollment.json").chmod(0o600)
        class Service:
            def pid(self):
                return 123
            def restart(self):
                raise AssertionError("already healthy runtime should not restart")
        atomic_record(installer_root/"health.json", {"pid":123,"component":component["sha256"],
            "source":component["source"],"hub":"fixture-hub","generation":1})
        installer = Installer(installer_root,"fixture.service","fixture-hub",Service())
        first = installer.activate("fixture-activation",component["sha256"],1)
        assert (installer_root/"launch.py").read_bytes() == (PROJECT/"flow/runtime_install.py").read_bytes()
        assert first["phase"] == "confirmed" and first["enrollment"]["native_receiver"] == "fixture-native"
        assert installer.activate("fixture-activation",component["sha256"],1) == first
        before = {p.name:p.read_bytes() for p in keys.iterdir()}
        subprocess.run(command, env=env, check=True, text=True)
        assert before == {p.name:p.read_bytes() for p in keys.iterdir()}
        grants = {row["id"]:row for row in admin.call("GET", "/grants")}
        for operation in ("inspect-migration", "rehearse-migration"):
            grant = grants["flow-native-"+operation]
            assert grant["job"] == "flow-deployment" and grant["revoked_by"] is None
        assert "flow-migrator" in before and "flow-compile" in before
        for tool in ("case.runtime.read.v1", "case.rehearse.v1"):
            grant = grants["flow-tester-" + tool.replace(".", "-")]
            assert grant["recipient"] == "flow-tester" and grant["revoked_by"] is None
            specialized = grants["flow-migrator-" + tool.replace(".", "-")]
            assert specialized["recipient"] == "flow-migrator" and specialized["revoked_by"] is None
        assert admin.call("GET", "/jobs/flow-deployment")["receiver"] == "fixture-native"
        worker = Client(url, (keys/"flow-tester").read_text().strip())
        worker.call("PUT", "/jobs/worker-utility-context", {"receiver":"ascin.coordination", "job_type":"ascin.case.v1"})
        marker = invoke(worker, "worker-marker", "worker-utility-context", "artifact.put.v1",
                        {"content":"worker context", "sha256":hashlib.sha256(b"worker context").hexdigest()})
        assert marker["state"] == "succeeded"
        status = invoke(worker, "worker-runtime", "worker-utility-context", "case.runtime.read.v1", {"case":"worker-marker"})
        assert status["result"]["case"] == "worker-marker"
        advertised = worker.call("GET", "/resolve/actions/worker-utility-context")
        assert {"case.runtime.read.v1", "case.rehearse.v1"} <= {item["tool"]["id"] for item in advertised}
        try:
            invoke(worker, "worker-foreign-runtime", "worker-utility-context", "case.runtime.read.v1", {"case":legacy})
        except RuntimeError as error:
            assert "case outside job authority" in str(error)
        else:
            raise AssertionError("worker read a different owner's runtime")
        for invalid in ({"production_receiver":"same"}, {"native_receiver":"same", "production_receiver":"same"},
                        {"automatic_disposable":"true"}, {"unexpected":True}):
            try:
                reconcile_profile(admin, keys, json.loads((runtime/"patch-maintenance.json").read_text()), invalid)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid enrollment profile accepted")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
    print("Packaged migration enrollment and replay passed on isolated Core.")
