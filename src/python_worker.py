"""Run one registered Python entry with bounded resources and no host data mounts."""
import json
from pathlib import Path
import resource
import subprocess
import sys
import tempfile


def limits():
    resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_AS, (256 * 1024 * 1024,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (10, 11))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


entry = Path(sys.argv[1]).resolve(strict=True)
command = ["/usr/bin/bwrap", "--unshare-user", "--unshare-all", "--disable-userns", "--die-with-parent",
           "--new-session", "--clearenv", "--ro-bind", "/usr", "/usr",
           "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
           "--ro-bind", str(entry), "/tool.py", "--chdir", "/", "--cap-drop", "ALL",
           "--", "/usr/bin/python3", "-ISB", "/tool.py"]
with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
    run = subprocess.run(command, stdin=sys.stdin.buffer, stdout=output, stderr=errors,
                         timeout=15, preexec_fn=limits)
    if run.returncode:
        errors.seek(0)
        sys.exit("isolated tool failed: " + errors.read(4096).decode(errors="replace"))
    output.seek(0)
    json.dump(json.load(output), sys.stdout, allow_nan=False)
