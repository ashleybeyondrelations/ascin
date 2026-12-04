"""Drive a child through the nested launcher on an isolated scripted-role Core.

The HTTP delivery receiver is the lifecycle fixture adapter, which installs and
executes the real retained executable. This does not claim native launcher-host
or production acceptance coverage.
"""
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

from git_pin import PROJECT
sys.path.insert(0,str(PROJECT/"flow"))
# The tests directory remains first for the lifecycle fixture module.
sys.path.insert(0,str(Path(__file__).resolve().parent))
from flow import exercise
from nested_fixture import NestedFixture


CHECKS = []


def launch(command, env, root, receiver, admin):
    keys = root/"keys"
    (keys/"target").write_text(receiver.token)
    (keys/"target").chmod(0o600)
    serving = admin.call("GET", "/hub")
    # The fixture receiver installs a standalone retained executable rather
    # than hosting launcher-managed Core targets; these local descriptors
    # constrain its nominal target paths for the generic launcher test.
    for name, hub_id, port in (("nested-core",serving["hub"],int(admin.url.rsplit(":",1)[1])),
                               ("nested-disposable","nested-disposable",1),
                               ("nested-baseline","nested-baseline",2)):
        host = root/name
        host.mkdir(mode=0o700,exist_ok=True)
        (host/"host.json").write_text(json.dumps({"hub_id":hub_id,"port":port,"repository":str(root/"source")}))
    profile = root/"nested.json"
    profile.write_text(json.dumps({"core":admin.url,"hub":serving["hub"],"host":"nested-core",
        "credentials":"keys","state":"flow.sqlite","definition":str(command[6]),"native_receiver":"target",
        "targets":{"disposable":"nested-disposable","baseline":"nested-baseline"}}))
    profile.chmod(0o600)
    nested = NestedFixture(profile)
    # Preserve historical revocations across the lifecycle's restart.
    if not CHECKS:
        nested.reconcile(admin)
    assert nested.ready()["ready"] is True
    if not CHECKS:
        from ascin_flow import Client
        manager_client = Client(admin.url,(keys/"flow-disposable-approver").read_text().strip())
        managers = manager_client.call("GET","/grant-managers")
        assert len(managers) == 2 and all(item["participant"] == "flow-disposable-approver" for item in managers)
        assert Client(admin.url,(keys/"flow-compile").read_text().strip()).call("GET","/grant-managers") == []
        CHECKS.append("manager reads expose only caller authorities")
        compiler = keys/"flow-compile"
        compiler_bytes = compiler.read_bytes()
        compiler.write_bytes((keys/"flow-route").read_bytes())
        try:
            nested.ready()
        except ValueError as error:
            assert "wrong Core identity" in str(error)
            CHECKS.append("wrong compiler identity held launch")
        else:
            raise AssertionError("another role token passed compiler readiness")
        compiler.write_bytes(compiler_bytes)
        # Revoke via the ordinary protected API, then restore the same narrow scope
        # under a fresh grant ID; revoked grants retain their historical meaning.
        admin.call("DELETE","/grants/flow-native-observe")
        try:
            nested.ready()
        except ValueError as error:
            assert "native grant is unavailable" in str(error)
            CHECKS.append("revoked delivery grant held launch")
        else:
            raise AssertionError("revoked delivery authority passed readiness")
        admin.call("PUT","/grants/nested-restored-observe",{"recipient":"flow-native-delivery", "job":"flow-deployment",
            "tool":"maintenance.observe.v1"})
        admin.call("DELETE","/grant-managers/flow-disposable-deploy")
        try:
            nested.ready()
        except ValueError as error:
            assert "delegated authority is unavailable" in str(error)
            CHECKS.append("revoked delegated approval held launch")
        else:
            raise AssertionError("revoked approval authority passed readiness")
        admin.call("PUT","/grant-managers/nested-restored-deploy",{"participant":"flow-disposable-approver",
            "role":"monitor.v1", "receiver":"target","tool":"maintenance.deploy.v1"})
    # Exercise deliberate disconnection on the cold launch, before the
    # receiver starts its real heartbeat for the remainder of the rehearsal.
    if "offline native delivery held child launch" not in CHECKS:
        receiver.call("PUT","/connectors/1/health",{"connected":False,"reported_site":"test"})
        try:
            nested.ready()
        except TimeoutError:
            CHECKS.append("unavailable native receiver held child launch")
        else:
            raise AssertionError("offline native delivery passed readiness")
        receiver.call("PUT","/connectors/1/health",{"connected":True,"reported_site":"test"})
        admin.call("PUT","/connectors/target/1/select",{"expected_serving":1})
    compiler = keys/"flow-compile"
    saved = compiler.read_bytes()
    compiler.unlink()
    try:
        nested.ready()
    except FileNotFoundError:
        CHECKS.append("missing compiler credential held child launch")
    else:
        raise AssertionError("missing compiler passed readiness")
    compiler.write_bytes(saved)
    compiler.chmod(0o600)
    process = nested.launch()
    environment = Path("/proc")/str(process.pid)/"environ"
    child_environment = environment.read_bytes().split(b"\0")
    assert not any(value.startswith((b"ASCIN_TOKEN=", b"ASCIN_NATIVE_CONTROL_TOKEN=",
                                     b"ASCIN_BATCH_REHEARSAL_PROFILE=")) for value in child_environment)
    CHECKS.append("child environment contains scoped credentials only")
    return process


if __name__ == "__main__":
    os.umask(0o077)
    folder = Path(tempfile.mkdtemp(prefix="ascin-nested-flow-"))
    try:
        exercise(folder,automatic=True,patch_only=True,flow_launcher=launch)
        print("Nested launch checks:", "; ".join(sorted(set(CHECKS))))
    except BaseException:
        print("Retained isolated failure state:",folder)
        for log in sorted((folder/"core/logs").glob("*")):
            content = log.read_text(errors="replace")
            if "error" in content.lower() or "fail" in content.lower():
                print(log.name,content[-4000:])
        raise
    else:
        shutil.rmtree(folder)
