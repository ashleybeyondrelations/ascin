"""Rootless guest confinement and a probe for its nested disposable worker."""
from pathlib import Path


def podman_namespace_options():
    # Bubblewrap writes the limit in its newly created user namespace, then enters
    # a child namespace so the payload cannot restore that limit. Podman normally
    # mounts all /proc/sys read-only. Mask every sibling of the required paths.
    masks = []
    for directory, visible in (
        ("/proc/sys", {"kernel", "user"}),
        ("/proc/sys/user", {"max_user_namespaces"}),
        ("/proc/sys/kernel", {"overflowuid", "overflowgid"}),
    ):
        masks.extend(str(p) for p in sorted(Path(directory).iterdir()) if p.name not in visible)
    opts = ["--security-opt", "unmask=/proc/sys", "--security-opt", "mask=" + ":".join(masks)]
    for name in ("overflowuid", "overflowgid"):
        path = "/proc/sys/kernel/" + name
        opts += ["--mount", f"type=bind,src={path},dst={path},ro"]
    return opts


def verify_nested_container(run, timeout, outside_path):
    # Verify the outer identity/security settings and an actual inner bwrap worker.
    outer = """import os,pathlib
status=dict(line.split(':',1) for line in pathlib.Path('/proc/self/status').read_text().splitlines() if ':' in line)
assert os.getuid()==1000 and os.getgid()==1000
assert int(status['CapEff'],16)==0 and int(status['NoNewPrivs'])==1 and int(status['Seccomp'])==2
assert not any(p.name != 'lo' for p in pathlib.Path('/sys/class/net').iterdir())
assert not os.path.exists('/run/podman/podman.sock') and not os.path.exists('/var/run/docker.sock')
"""
    run(["python3", "-IB", "-c", outer], check=True, timeout=timeout)
    base = ["/usr/bin/bwrap", "--unshare-user", "--unshare-all", "--disable-userns",
            "--die-with-parent", "--new-session", "--clearenv", "--cap-drop", "ALL",
            "--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib",
            "--symlink", "usr/lib64", "/lib64", "--symlink", "usr/bin", "/bin",
            "--dev", "/dev", "--tmpfs", "/tmp", "--"]
    run([*base, "/usr/bin/true"], check=True, timeout=timeout)
    inner = """import ctypes,errno,os,sys
libc=ctypes.CDLL(None,use_errno=True)
assert libc.unshare(0x10000000)==-1 and ctypes.get_errno()==errno.ENOSPC
assert os.getuid()==1000 and not os.path.exists(sys.argv[1])
# Python on a full distribution can coerce the C locale during startup.
assert set(os.environ) <= {'PWD','LC_CTYPE'} and os.environ.get('LC_CTYPE','C.UTF-8') in ('C.UTF-8','C.utf8'), sorted(os.environ)
"""
    run([*base, "/usr/bin/python3", "-ISB", "-c", inner, str(outside_path)], check=True, timeout=timeout)
