"""Transfer a managed, pinned Git checkout into a single-use release-check guest."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile


def check_in_guest(profile, operation, commit, cargo_args):
    if cargo_args != ["test", "--locked"]:
        raise ValueError("release VM requires the registered full cargo test --locked suite")
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        raise ValueError("release VM needs a full Git commit")
    if subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != commit:
        raise ValueError("release VM checkout differs from the pinned commit")
    timeout = profile.get("release_check_timeout", 1200)
    if type(timeout) is not int or not 1 <= timeout <= 86400:
        raise ValueError("release_check_timeout must be between 1 and 86400 seconds")
    binding = json.dumps([str(Path.cwd()), operation, commit]).encode()
    slot = "case-" + hashlib.sha256(binding).hexdigest()[:36]
    guest = Guest(profile, slot)
    work = "/var/lib/ascin/release-check"
    source = work + "/source"
    with tempfile.TemporaryDirectory() as temporary:
        archive = Path(temporary) / "objects.tar"
        # with_checkout fetched the pinned commit to a new shallow repo. Send its
        # object database, without host Git configuration, hooks, or credentials.
        with tarfile.open(archive, "w") as objects:
            objects.add(".git/objects", arcname="objects")
            if Path(".git/shallow").exists():
                objects.add(".git/shallow", arcname="shallow")
        try:
            if guest.folder.exists():
                guest.destroy()
            guest.ensure()
            probe = guest.run(["/usr/bin/bwrap", "--unshare-user", "--unshare-all", "--disable-userns",
                               "--die-with-parent", "--new-session", "--clearenv", "--cap-drop", "ALL",
                               "--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib",
                               "--symlink", "usr/lib64", "/lib64", "--symlink", "usr/bin", "/bin",
                               "--dev", "/dev", "--tmpfs", "/tmp", "--", "/usr/bin/true"],
                              capture_output=True, text=True, check=False, timeout=30)
            if probe.returncode:
                raise RuntimeError("release VM image lacks usable unprivileged bubblewrap: "
                                   + probe.stderr.strip()[-1024:])
            guest.run(["mkdir", "-p", work], check=True)
            guest.push(archive, work + "/objects.tar")
            guest.run(["git", "init", "-q", "--object-format=" + ("sha1" if len(commit) == 40 else "sha256"),
                       source], check=True)
            guest.run(["tar", "-C", source + "/.git", "-xf", work + "/objects.tar"], check=True)
            guest.run(["git", "-C", source, "checkout", "-q", "--detach", commit], check=True)
            actual = guest.run(["git", "-C", source, "rev-parse", "HEAD"], check=True,
                               capture_output=True, text=True).stdout.strip()
            if actual != commit:
                raise RuntimeError("guest checkout differs from reviewed candidate")
            # Guest profile supplies the independent Rust toolchain and registry.
            # The case code only executes after the guest has verified its pin.
            # Software emulation can starve bounded service probes when the
            # Rust harness starts multiple full-stack tests at once. Keep every
            # test and its existing timeout, and run one harness thread on TCG.
            environment = ["env", "CARGO_NET_OFFLINE=true"]
            if profile.get("accel", "kvm") == "tcg":
                environment.append("RUST_TEST_THREADS=1")
            guest.run(["bash", "-lc", 'cd "$1" && shift && exec "$@"',
                       "release-check", source, *environment, "cargo", "test", "--locked"],
                      check=True, timeout=timeout)
        finally:
            guest.destroy()


if __name__ == "__main__":
    with open(os.environ["ASCIN_RELEASE_VM_CONFIG"], encoding="utf-8") as stream:
        config = json.load(stream)
    if config["image_sha256"] != sys.argv[3]:
        raise ValueError("release VM enrollment changed before execution")
    check_in_guest(config, sys.argv[1], sys.argv[2], sys.argv[4:])
