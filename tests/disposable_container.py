"""Exercise a real enrolled, rootless, case-owned Podman installation."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "flow"))
from disposable_container import Guest, stage_controller
from runtime_install import digest


def rehearse(profile):
    with tempfile.TemporaryDirectory() as directory:
        base = Path(directory)
        component = base / "installed-controller"
        component.mkdir()
        controller = component / "ascin_flow.py"
        controller.write_text("# pinned controller\n")
        manifest = {"version":1, "source":"a"*40, "files":{"ascin_flow.py":digest(controller.read_bytes())}}
        (component / "component.json").write_text(json.dumps(manifest))
        (component / "local-credentials.json").write_text('{"local":"fixture"}')
        export = base / "export"
        stage_controller(component, export)
        assert {path.name for path in export.iterdir()} == {"ascin_flow.py", "component.json"}
        config = {**profile, "root":directory, "guest_repository":"/workspace/candidate"}
        guest = Guest(config, "case-" + uuid.uuid4().hex + "0000")
        try:
            guest.ensure()
            first = json.loads(guest.record.read_text())
            assert first["image_sha256"] == profile["podman_image"][7:]
            guest.ensure()
            staged = base / "payload"
            staged.write_bytes(b"pinned payload\n")
            for destination in ("/var/lib/ascin/marker", "/workspace/candidate/marker"):
                guest.push(staged, destination)
            result = guest.run(["sh", "-ec",
                                'test "$ASCIN_DISPOSABLE_RUNTIME" = container; test -z "${ASCIN_TOKEN:-}"; '
                                'test ! -e "$1"; test -r /opt/ascin-vm-controller/vm_slot_guest.py; '
                                'test ! -w /opt/ascin-vm-controller/vm_slot_guest.py', "probe", directory])
            assert result.returncode == 0
            guest.control(["stop", first["instance"]], stdout=subprocess.DEVNULL)
            guest.ensure()
            assert first["instance"] == json.loads(guest.record.read_text())["instance"]
            for file in ("/var/lib/ascin/marker", "/workspace/candidate/marker"):
                assert guest.run(["cat", file], capture_output=True).stdout == staged.read_bytes()
            print("Per-case container retained its installed data and source across restart:", first["instance"])
        finally:
            guest.destroy()
        assert not guest.folder.exists() and not guest.exists("container", guest.name)
        assert all(not guest.exists("volume", guest.name + suffix) for suffix in ("-data", "-repo"))
        guest.destroy()


if __name__ == "__main__":
    rehearse(json.loads(Path(sys.argv[1]).read_text()))
