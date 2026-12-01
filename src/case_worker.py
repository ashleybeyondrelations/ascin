"""Execute an issue regression against the reviewed source in a read-only Linux namespace."""
import json
import os
import resource
import subprocess
import sys
import tempfile


def limits():
    resource.setrlimit(resource.RLIMIT_AS, (512 << 20,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (20, 21))
    resource.setrlimit(resource.RLIMIT_FSIZE, (1 << 20,) * 2)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


tree, regression = sys.argv[1:]
command = ["/usr/bin/bwrap", "--unshare-user", "--unshare-all", "--disable-userns", "--die-with-parent", "--new-session",
           "--clearenv", "--cap-drop", "ALL", "--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib",
           "--symlink", "usr/lib64", "/lib64", "--symlink", "usr/bin", "/bin",
           "--ro-bind", tree, "/source", "--tmpfs", "/source/.git", "--ro-bind", regression, "/regression.py",
           "--size", str(32 << 20), "--tmpfs", "/tmp", "--dev", "/dev", "--chdir", "/source",
           "--setenv", "PATH", "/usr/bin:/bin", "--", "/usr/bin/python3", "-ISB", "/regression.py"]
with tempfile.TemporaryFile() as output:
    run = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, timeout=30, preexec_fn=limits)
    output.seek(0)
    detail = output.read(8192).decode(errors="replace")
    if run.returncode < 0 or detail.startswith("bwrap:"):
        raise RuntimeError("regression environment failed: " + detail[:256])
    print(json.dumps({"passed": run.returncode == 0, "output": detail}))
