"""Execute a source regression with trusted, bounded resources and diagnostics."""
import json
import os
import resource
import signal
import subprocess
import sys
import threading


file_bytes = int(sys.argv[3])
if not 1 <= file_bytes <= 16 << 20:
    raise ValueError("source_test_file_bytes must be between 1 and 16777216")


def limits():
    resource.setrlimit(resource.RLIMIT_AS, (512 << 20,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (20, 21))
    resource.setrlimit(resource.RLIMIT_FSIZE, (file_bytes,) * 2)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


# Runs inside the namespace to observe SIGXFSZ even when SQLite rolls back its file.
# Environment failures never supply a failing product baseline.
wrapper = r'''
import errno, os, runpy, signal, subprocess, sys
file_budget = int(sys.argv[1])
sys.argv = ['/regression.py']
file_limit_hit = False
def file_limit_signal(signum, frame):
    global file_limit_hit
    file_limit_hit = True
signal.signal(signal.SIGXFSZ, file_limit_signal)
try:
    runpy.run_path('/regression.py', run_name='__main__')
except BaseException as error:
    if isinstance(error, SystemExit) and error.code in (None, 0):
        raise
    child_file_limit = isinstance(error, subprocess.CalledProcessError) and error.returncode in (-signal.SIGXFSZ, 128 + signal.SIGXFSZ)
    if file_limit_hit or child_file_limit or isinstance(error, OSError) and error.errno == errno.EFBIG:
        print('source-test environment prerequisite: per-file budget exhausted', flush=True)
        os._exit(86)
    if (isinstance(error, OSError) and error.errno == errno.ENOSPC) or os.statvfs('/tmp').f_bavail == 0:
        print('source-test environment prerequisite: scratch budget exhausted (33554432 bytes)', flush=True)
        os._exit(87)
    raise
finally:
    if file_limit_hit:
        print('source-test environment prerequisite: per-file budget exhausted', flush=True)
        os._exit(86)
'''
tree, regression = sys.argv[1:3]
command = ["/usr/bin/bwrap", "--unshare-user", "--unshare-all", "--disable-userns", "--die-with-parent", "--new-session",
           "--clearenv", "--cap-drop", "ALL", "--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib",
           "--symlink", "usr/lib64", "/lib64", "--symlink", "usr/bin", "/bin",
           "--ro-bind", tree, "/source", "--tmpfs", "/source/.git", "--ro-bind", regression, "/regression.py",
           "--size", str(32 << 20), "--tmpfs", "/tmp", "--dev", "/dev", "--chdir", "/source",
           "--setenv", "PATH", "/usr/bin:/bin", "--", "/usr/bin/python3", "-ISB", "-c", wrapper, str(file_bytes)]
# Drain output independently of fixture RLIMIT_FSIZE; retain at most 8192 bytes.
run = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, preexec_fn=limits,
                       start_new_session=True)
detail = bytearray()
def drain():
    while True:
        chunk = run.stdout.read(8192)
        if not chunk:
            break
        detail.extend(chunk[:max(0, 8192 - len(detail))])
reader = threading.Thread(target=drain, daemon=True)
reader.start()
try:
    run.wait(timeout=30)
except subprocess.TimeoutExpired:
    os.killpg(run.pid, signal.SIGKILL)
    run.wait()
    raise RuntimeError('source-test environment prerequisite: wall-time budget exhausted (30 seconds)')
reader.join(timeout=2)
output = detail.decode(errors="replace")
if run.returncode in (86, -signal.SIGXFSZ, 128 + signal.SIGXFSZ):
    raise RuntimeError(f'source-test environment prerequisite: per-file budget exhausted (source_test_file_bytes={file_bytes}); operator settings correction and exact-test rerun required')
if run.returncode == 87:
    raise RuntimeError('source-test environment prerequisite: scratch budget exhausted (33554432 bytes)')
if run.returncode < 0 or run.returncode in (137, 152) or output.startswith("bwrap:"):
    raise RuntimeError("regression environment failed: " + output[:256])
print(json.dumps({"passed": run.returncode == 0, "output": output,
                  "source_test_file_bytes": file_bytes, "scratch_bytes": 32 << 20,
                  "diagnostic_bytes": 8192}))
