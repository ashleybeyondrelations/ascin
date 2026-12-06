"""Run a case-authored rehearsal outside its isolated Podman test environment.

Core supplies verified source, executable and script references. The script sees
only the private container, its source checkout and the selected executable.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import signal
import tempfile

WORK = "/var/lib/ascin/release-test"
SOURCE = WORK + "/source"


def verify_runtime(run, bindings, timeout):
    code = """import hashlib,json,pathlib,subprocess,sys
root=pathlib.Path(sys.argv[1]); proof=json.loads(sys.argv[2])
assert subprocess.check_output(['git','-C',root/'source','rev-parse','HEAD'],text=True).strip()==proof['commit']
subprocess.run(['git','-C',root/'source','diff','--quiet','HEAD','--'],check=True)
for name,sha in proof['files'].items():
    with (root/name).open('rb') as stream: assert hashlib.file_digest(stream,'sha256').hexdigest()==sha
"""
    run(["python3", "-IB", "-c", code, WORK, json.dumps(bindings)], check=True, timeout=timeout)


def execute(packet, runner):
    profile = packet["profile"]
    timeout = profile.get("release_check_timeout", 1200)
    if type(timeout) is not int or not 1 <= timeout <= 86400:
        raise ValueError("invalid enrolled rehearsal deadline")
    binary = Path(packet["binary"])
    with binary.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != packet["artifact_sha256"]:
            raise ValueError("rehearsal executable differs from its receipt")
    source = Path(packet["source"])
    if subprocess.check_output(["git", "-C", source, "rev-parse", "HEAD"], text=True).strip() != packet["commit"]:
        raise ValueError("rehearsal source differs from its pin")
    bindings = {"commit":packet["commit"], "files":{"target/debug/ascin":packet["artifact_sha256"]}}
    with tempfile.TemporaryDirectory(prefix="ascin-rehearsal-") as directory:
        root = Path(directory)
        script = root / "rehearsal.py"
        script.write_text(packet["script"], encoding="utf-8")
        archive = root / "inputs.tar"
        with tarfile.open(archive, "w") as bundle:
            bundle.add(source, arcname="source", recursive=True)
            bundle.add(binary, arcname="target/debug/ascin")
            bundle.add(script, arcname="rehearsal.py")
        outcome = {}

        def scenario(run):
            with tempfile.TemporaryFile() as output:
                result = run(["python3", "-IB", WORK + "/rehearsal.py", SOURCE,
                              WORK + "/target/debug/ascin", json.dumps(packet.get("arguments") or {})],
                             stdout=output, stderr=subprocess.STDOUT, check=False, timeout=timeout)
                size = output.seek(0, os.SEEK_END)
                output.seek(max(0, size - 16384))
                text = output.read().decode(errors="replace")
            outcome.update(passed=result.returncode == 0, output=text, output_truncated=size > 16384)

        image = runner(profile, archive, bindings, [], timeout, scenario=scenario)
    return {**outcome, "commit":packet["commit"], "artifact_sha256":packet["artifact_sha256"],
            "program_sha256":hashlib.sha256(packet["script"].encode()).hexdigest(),
            "runtime":"rootless-podman", "image":image}


def main():
    def stop(_signal, _frame):
        raise InterruptedError("rehearsal cancelled")
    signal.signal(signal.SIGTERM, stop)
    packet = json.load(sys.stdin)
    try:
        result = execute(packet, nested_container_tests)
    except Exception as error:
        # Diagnostic text comes from the controller, never a credential-bearing packet.
        result = {"error":str(error)[-2048:]}
    print(json.dumps(result))


if __name__ == "__main__":
    main()
