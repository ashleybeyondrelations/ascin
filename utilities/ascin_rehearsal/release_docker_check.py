"""Run precompiled release tests inside an operator-selected, single-use container."""
import re
import subprocess
import time
import uuid


def docker_tests(profile, archive, bindings, groups, timeout):
    image = profile.get("docker_image")
    if not isinstance(image, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
        raise ValueError("Docker release tests need an enrolled local image ID")
    container = "ascin-release-" + uuid.uuid4().hex
    deadline = time.monotonic() + timeout

    def run(argv, **kwargs):
        kwargs["timeout"] = min(kwargs.pop("timeout", timeout), max(1, deadline - time.monotonic()))
        return subprocess.run(
            ["docker", "exec", "--workdir", SOURCE, container,
             "/usr/bin/env", "-i", "PATH=/usr/bin:/bin", "HOME=/tmp", "LC_ALL=C",
             "CARGO_MANIFEST_DIR=" + SOURCE, "CARGO_TARGET_DIR=/tmp/release-fixture-target",
             "CARGO_NET_OFFLINE=true", *argv], **kwargs)

    # The worker only receives the archived checkout and the compiled test binaries.
    # The daemon and its socket are accessible exclusively from the controller.
    command = ["docker", "run", "--detach", "--rm", "--pull=never", "--name", container,
               "--network=none", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
               "--user=65534:65534", "--pids-limit=512", "--memory=4g",
               "--tmpfs", WORK + ":rw,exec,nosuid,nodev,uid=65534,gid=65534,mode=0700,size=2g",
               "--tmpfs", "/tmp:rw,exec,nosuid,nodev,mode=1777,size=1g",
               "--entrypoint", "/bin/sleep", image, str(timeout + 30)]
    try:
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, timeout=30)
        with archive.open("rb") as payload:
            subprocess.run(["docker", "exec", "-i", container, "tar", "--no-same-owner",
                            "-C", WORK, "-xf", "-"], stdin=payload, check=True, timeout=timeout)
        verify_runtime(run, bindings, timeout)
        run_groups(run, groups, timeout)
        verify_runtime(run, bindings, timeout)
        return image
    finally:
        # sleep also bounds lifetime if the controller exits before cleanup.
        subprocess.run(["docker", "rm", "-f", "-v", container],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
