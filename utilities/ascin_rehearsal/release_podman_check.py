"""Run reviewed nested-user-namespace harnesses in a disposable rootless Podman container."""
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time


class PodmanUnavailable(RuntimeError):
    """The enrolled Podman runner could not start the test suite."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def nested_container_tests(profile, archive, bindings, groups, timeout, *, scenario=None):
    image = profile.get("podman_image", "")
    if image == "":
        raise PodmanUnavailable("image-not-enrolled")
    if not isinstance(image, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
        raise ValueError("nested release tests require a pinned local podman_image ID")
    binary = profile.get("podman", "/usr/bin/podman")
    if not isinstance(binary, str) or not os.path.isabs(binary) or os.geteuid() == 0:
        raise ValueError("nested release tests require an unprivileged account and an absolute Podman path")
    engine = [binary, "--remote=false"]
    deadline = time.monotonic() + timeout

    def control(args, **kwargs):
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("rootless Podman release tests exceeded their deadline")
        kwargs["timeout"] = min(kwargs.pop("timeout", timeout), left)
        return subprocess.run([*engine, *args], **kwargs)

    def preflight(reason, action, *args, **kwargs):
        try:
            return action(*args, **kwargs)
        except (FileNotFoundError, PermissionError, subprocess.CalledProcessError,
                subprocess.TimeoutExpired, TimeoutError) as error:
            raise PodmanUnavailable(reason) from error

    # A fresh systemd user service can require initial rootless namespace setup.
    preflight("engine-unavailable", control, ["unshare", "/usr/bin/true"], check=True)
    info = preflight("engine-unavailable", control, ["info", "--format", "{{.Host.Security.Rootless}}"],
                     check=True, capture_output=True, text=True)
    if info.stdout.strip() != "true":
        raise ValueError("nested release tests require a local rootless Podman engine")
    local = preflight("image-unavailable", control, ["image", "inspect", "--format", "{{.Id}}", image],
                      check=True, capture_output=True, text=True)
    if local.stdout.strip().removeprefix("sha256:") != image[7:]:
        raise ValueError("rootless Podman resolved a different release image")

    graph = preflight("engine-unavailable", control, ["info", "--format", "{{.Store.GraphRoot}}"],
                      check=True, capture_output=True, text=True).stdout.strip()
    mount = ["unshare", *engine, "image"]
    with tempfile.TemporaryDirectory(prefix="ascin-podman-cid-") as temp:
        cid = Path(temp) / "cid"
        container_name = Path(temp).name
        opts = ["run", "--detach", "--rm", "--pull=never", "--name", container_name, "--cidfile", str(cid),
                "--network=none", "--stop-timeout=1", "--read-only", "--http-proxy=false", "--cap-drop=ALL",
                "--security-opt=no-new-privileges", "--uidmap=1000:0:1", "--gidmap=1000:0:1",
                "--user=1000:1000", "--memory=4g", "--pids-limit=512",
                # Capacity includes the normal Core reserve and concurrent work
                # estimates. tmpfs allocates pages only as fixtures write them.
                "--tmpfs", WORK + ":rw,exec,nosuid,nodev,mode=1777,size=8g",
                "--tmpfs", "/tmp:rw,exec,nosuid,nodev,mode=1777,size=1g",
                *podman_namespace_options(), "--entrypoint=/bin/sleep"]
        # The host account may have only one UID mapping. Copying OCI layers into
        # a different user map then cannot map image UID 0. Podman can mount the
        # exact image and use its read-only filesystem under the non-root map.
        layer = Path(preflight("image-unavailable", control, [*mount, "mount", image], check=True,
                               capture_output=True, text=True).stdout.strip())
        try:
            if not layer.is_absolute() or ".." in layer.parts or Path(graph) not in layer.parents:
                raise ValueError("Podman returned a root filesystem outside its image storage")
            preflight("container-unavailable", control, [*opts, "--rootfs", str(layer), str(timeout+30)],
                      check=True, stdout=subprocess.DEVNULL)
            container = cid.read_text().strip()
            if not re.fullmatch(r"[0-9a-f]{64}", container):
                raise ValueError("invalid Podman container identity")
            with archive.open("rb") as payload:
                control(["exec", "-i", container, "tar", "--no-same-owner", "-C", WORK, "-xf", "-"],
                        stdin=payload, check=True)

            def run(argv, **kwargs):
                return control(["exec", "--workdir", SOURCE, container, "/usr/bin/env", "-i",
                                "PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/tmp", "LC_ALL=C",
                                "TMPDIR=" + WORK + "/tmp",
                                "ASCIN_CARGO_PROCLESS=1", "CARGO_HOME=/tmp/release-cargo", "CARGO_MANIFEST_DIR=" + SOURCE,
                                "CARGO_TARGET_DIR=/tmp/release-fixture-target", "CARGO_NET_OFFLINE=true",
                                *argv], **kwargs)

            run(["mkdir", "-p", WORK + "/tmp"], check=True)
            preflight("nested-userns-unavailable", verify_nested_container, run, timeout, SOURCE)
            verify_runtime(run, bindings, timeout)
            run(["sh", "-ec", 'mkdir -p "$CARGO_HOME"; if test -d /opt/ascin-toolchain/cargo/registry; then '
                 'cp -R /opt/ascin-toolchain/cargo/registry "$CARGO_HOME/"; fi'], check=True)
            if scenario is None:
                run_groups(run, groups, timeout)
            else:
                scenario(run)
            return image
        finally:
            try:
                subprocess.run([*engine, "rm", "--force", "--ignore", container_name], check=True,
                               stdout=subprocess.DEVNULL, timeout=30)
            finally:
                subprocess.run([*engine, *mount, "unmount", image], check=True, stdout=subprocess.DEVNULL, timeout=30)
