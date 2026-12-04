"""Build a pinned test inventory natively and run every check in its reviewed runtime."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

WORK = "/var/lib/ascin/release-test"
SOURCE = WORK + "/source"
TARGET = WORK + "/target"
POLICY = "tests/release-runtimes.json"
LANES = ("native", "docker", "container-userns", "vm")
PODMAN_FIRST = "container-userns-or-vm"
POLICY_LANES = (*LANES, PODMAN_FIRST)


def file_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def copy_checkout(original, destination, commit):
    # The worker's shallow Git fetch contains just the pinned object closure.
    # Create fresh config and index; never stage host hooks, remotes or tokens.
    git_env = {"PATH":"/usr/bin:/bin", "HOME":str(destination.parent),
               "GIT_CONFIG_NOSYSTEM":"1", "GIT_TERMINAL_PROMPT":"0"}
    fmt = "sha1" if len(commit) == 40 else "sha256"
    subprocess.run(["git", "init", "-q", "--template=", "--object-format=" + fmt, destination],
                   check=True, env=git_env)
    objects = original / ".git/objects"
    if (objects / "info/alternates").exists():
        raise ValueError("release checkout must have its own pinned Git objects")
    shutil.copytree(objects, destination / ".git/objects", dirs_exist_ok=True)
    shallow = original / ".git/shallow"
    if shallow.is_file():
        shutil.copyfile(shallow, destination / ".git/shallow")
    subprocess.run(["git", "-C", destination, "-c", "core.hooksPath=/dev/null", "checkout",
                    "-q", "--detach", commit], check=True, env=git_env)


def classify(target, names, rule):
    if not isinstance(rule, dict) or set(rule) - {"tests", "default"}:
        raise ValueError(f"invalid release runtime policy for {target}")
    specific = rule.get("tests", {})
    default = rule.get("default")
    if not isinstance(specific, dict) or (default is not None and default not in POLICY_LANES):
        raise ValueError(f"invalid runtime assignment for {target}")
    if set(specific) - set(names):
        raise ValueError(f"reviewed tests missing from {target}: {sorted(set(specific) - set(names))}")
    if any(value not in POLICY_LANES for value in specific.values()):
        raise ValueError(f"unrecognized runtime for {target}")
    unclassified = sorted(name for name in names if name not in specific and default is None)
    if unclassified:
        raise ValueError(f"unclassified release tests in {target}: {unclassified}")
    return {name:specific.get(name, default) for name in sorted(names)}


def test_inventory(source, target, timeout):
    build_args = cargo_namespace(source, target, source_path=SOURCE, target_path=TARGET,
                                 writable_source=False)
    cargo = [*build_args, "--", "/rust/bin/cargo"]
    metadata = json.loads(subprocess.check_output(
        [*cargo, "metadata", "--format-version=1", "--no-deps", "--locked"], timeout=timeout))
    expected = set()
    for package in metadata["packages"]:
        if package["id"] not in metadata["workspace_default_members"]:
            continue
        for item in package["targets"]:
            if item.get("doctest") and "lib" in item["kind"]:
                raise ValueError("release runner requires an explicit rustdoc test inventory for this package")
            if not item["test"]:
                continue
            key = item["kind"][0] + ":" + item["name"]
            if key in expected:
                raise ValueError(f"ambiguous release test target {key}")
            expected.add(key)

    command = [*cargo, "test", "--locked", "--no-run", "--message-format=json-render-diagnostics"]
    print("Compiling the full release test inventory in the native sandbox", flush=True)
    with tempfile.TemporaryFile() as messages:
        subprocess.run(command, stdout=messages, check=True, timeout=timeout)
        messages.seek(0)
        artifacts, harnesses = {}, {}
        for line in messages:
            row = json.loads(line)
            if row.get("reason") != "compiler-artifact" or not row.get("executable"):
                continue
            path = Path(row["executable"]).relative_to(TARGET)
            host = (target / path).resolve(strict=True)
            if (host != target / path or not host.is_relative_to(target) or not host.is_file()
                    or not os.access(host, os.X_OK)):
                raise ValueError("Cargo returned an invalid release-test executable")
            file = "target/" + str(path)
            artifacts[file] = host
            if row["profile"]["test"]:
                item = row["target"]
                key = item["kind"][0] + ":" + item["name"]
                if key in harnesses:
                    raise ValueError(f"duplicate test harness {key}")
                harnesses[key] = file
    if not expected or expected != set(harnesses):
        raise ValueError(f"compiled test harnesses differ from Cargo metadata: {expected ^ set(harnesses)}")
    compiler = subprocess.check_output([*build_args, "--", "/rust/bin/rustc", "-vV"],
                                       text=True, timeout=timeout).strip()
    return artifacts, harnesses, compiler


def installed_inventory(run, harness, timeout):
    result = run([WORK + "/" + harness, "--list", "--format=terse"], check=True,
                 capture_output=True, text=True, timeout=timeout)
    names = []
    for line in result.stdout.splitlines():
        if not line.endswith(": test"):
            raise ValueError(f"unsupported release test enumeration in {harness}: {line[:160]}")
        name = line[:-len(": test")]
        if not name or name.startswith("-") or len(name.encode()) > 240 or name in names:
            raise ValueError(f"invalid or duplicate release test in {harness}")
        names.append(name)
    return names


def verify_runtime(run, bindings, timeout):
    script = """import hashlib,json,pathlib,subprocess,sys
root = pathlib.Path(sys.argv[1]); proof=json.loads(sys.argv[2]); src=root/'source'
if subprocess.check_output(['git','-C',src,'rev-parse','HEAD'],text=True).strip()!=proof['commit']:
    raise SystemExit('release check source pin changed')
subprocess.run(['git','-C',src,'diff','--quiet','HEAD','--'],check=True)
for rel, expected in proof['files'].items():
    with (root/rel).open('rb') as f:
        if hashlib.file_digest(f,'sha256').hexdigest()!=expected: raise SystemExit('release check binary differs: '+rel)
"""
    run(["python3", "-IB", "-c", script, WORK, json.dumps(bindings)], check=True, timeout=timeout)


def run_groups(run, groups, timeout):
    for harness, names in groups:
        print(f"Running {len(names)} registered checks in {harness}", flush=True)
        argv = [WORK + "/" + harness, "--exact", "--test-threads=1", "--format=terse", *names]
        with tempfile.TemporaryFile() as output:
            timed_out = False
            try:
                proc = run(argv, stdout=output, stderr=subprocess.STDOUT, check=False, timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
            size = output.seek(0, os.SEEK_END)
            output.seek(max(0, size - 32768))
            tail = output.read().decode(errors="replace").rstrip()
        if timed_out:
            raise TimeoutError(f"{harness} exceeded {timeout}s while checking {names}:\n{tail}")
        # libtest's final summary counts exactly the selected tests. A newly
        # ignored test or unmatched filter cannot silently satisfy the gate.
        summary = re.search(r"^test result: ok\. (\d+) passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out;[^\n]*$",
                            tail.splitlines()[-1] if tail else "")
        if proc.returncode or not summary or int(summary[1]) != len(names):
            raise RuntimeError(f"{harness} failed to prove {names}:\n{tail}")
        for name in names:
            print(f"test {name} ... ok", flush=True)


def vm_tests(profile, slot, archive, bindings, groups, timeout):
    guest = Guest(profile, slot)
    if guest.folder.exists():
        guest.destroy()
    try:
        guest.ensure()
        probe = guest.run(["/usr/bin/bwrap", "--unshare-user", "--unshare-all", "--disable-userns",
                           "--die-with-parent", "--new-session", "--clearenv", "--cap-drop", "ALL",
                           "--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib",
                           "--symlink", "usr/lib64", "/lib64", "--symlink", "usr/bin", "/bin",
                           "--dev", "/dev", "--tmpfs", "/tmp", "--", "/usr/bin/true"],
                          capture_output=True, text=True, check=False, timeout=30)
        if probe.returncode:
            raise RuntimeError("release VM image lacks usable unprivileged bubblewrap: " + probe.stderr[-1024:])
        guest.run(["mkdir", WORK], check=True)
        guest.push(archive, WORK + "/inputs.tar")
        guest.run(["tar", "-C", WORK, "-xf", WORK + "/inputs.tar"], check=True, timeout=timeout)

        def run(argv, **kwargs):
            return guest.run(
                ["bash", "-lc", 'export CARGO_MANIFEST_DIR="$1" CARGO_TARGET_DIR=/tmp/release-fixture-target '
                 'CARGO_NET_OFFLINE=true; cd "$1" && shift && exec "$@"', "release-check", SOURCE, *argv], **kwargs)
        verify_runtime(run, bindings, timeout)
        run_groups(run, groups, timeout)
    finally:
        guest.destroy()


def run_nested_checks(profile, groups, slot, archive, bindings, timeout):
    preferred = groups[PODMAN_FIRST]
    required = groups["container-userns"]
    podman_image = None
    fallback = None
    if required or preferred:
        try:
            podman_image = nested_container_tests(profile, archive, bindings, required + preferred, timeout)
        except PodmanUnavailable as error:
            if required:
                raise
            fallback = {"from": "container-userns", "reason": error.reason}
            print(f"Podman preflight unavailable ({error.reason}); running the reviewed checks in the VM",
                  flush=True)
            groups["vm"].extend(preferred)
        else:
            groups["container-userns"].extend(preferred)
    if groups["vm"]:
        vm_tests(profile, slot, archive, bindings, groups["vm"], timeout)
    return podman_image, fallback


def check_release(profile, operation, commit, cargo_args):
    if cargo_args != ["test", "--locked"] or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", commit):
        raise ValueError("release check needs the registered full cargo test --locked suite and exact commit")
    if subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != commit:
        raise ValueError("release checkout differs from the reviewed commit")
    timeout = profile.get("release_check_timeout", 1200)
    if type(timeout) is not int or not 1 <= timeout <= 86400:
        raise ValueError("release_check_timeout must be between 1 and 86400 seconds")
    mode = subprocess.check_output(["git", "ls-tree", commit, "--", POLICY], text=True)
    if not mode.startswith(("100644 blob ", "100755 blob ")):
        raise ValueError(f"reviewed candidate requires a regular {POLICY} runtime policy")
    policy_bytes = subprocess.check_output(["git", "show", commit + ":" + POLICY])
    policy = json.loads(policy_bytes)
    if (not isinstance(policy, dict) or set(policy) != {"version", "targets"}
            or policy["version"] != 1 or not isinstance(policy["targets"], dict)):
        raise ValueError("unsupported release runtime policy")
    original = Path.cwd()
    with tempfile.TemporaryDirectory() as temporary:
        folder = Path(temporary).resolve()
        source, target = folder / "source", folder / "target"
        target.mkdir()
        copy_checkout(original, source, commit)
        artifacts, harnesses, compiler = test_inventory(source, target, timeout)
        if set(policy["targets"]) != set(harnesses):
            raise ValueError(f"unclassified or missing release harnesses: {set(policy['targets']) ^ set(harnesses)}")
        bindings = {"commit":commit, "files":{file:file_digest(path) for file,path in sorted(artifacts.items())}}
        sandbox = cargo_namespace(source, target, source_path=SOURCE, target_path=TARGET, writable_target=False)
        def run(argv, **kwargs):
            return subprocess.run([*sandbox, "--setenv", "CARGO_MANIFEST_DIR", SOURCE, "--setenv",
                                   "CARGO_TARGET_DIR", "/tmp/release-fixture-target", "--", *argv], **kwargs)
        # Discovery runs without write access to the checkout or the retained binaries.
        discovery = cargo_namespace(source, target, source_path=SOURCE, target_path=TARGET,
                                    writable_source=False, writable_target=False)
        def listing(argv, **kwargs):
            return subprocess.run([*discovery, "--", *argv], **kwargs)
        groups = {lane:[] for lane in POLICY_LANES}
        decisions = {}
        for key,file in sorted(harnesses.items()):
            names = installed_inventory(listing, file, timeout)
            lanes = classify(key, names, policy["targets"][key])
            decisions[key] = {"executable":file, "tests":lanes}
            for lane in POLICY_LANES:
                selected = [name for name, assignment in lanes.items() if assignment == lane]
                if selected:
                    groups[lane].append((file, selected))
        if not any(groups.values()):
            raise ValueError("release checked no tests")
        archive = folder / "inputs.tar"
        if any(groups[lane] for lane in POLICY_LANES if lane != "native"):
            with tarfile.open(archive, "w") as pack:
                pack.add(source, arcname="source")
                for file,path in sorted(artifacts.items()):
                    pack.add(path, arcname=file)
        if groups["native"]:
            verify_runtime(run, bindings, timeout)
            run_groups(run, groups["native"], timeout)
        docker_image = None
        if groups["docker"]:
            docker_image = docker_tests(profile, archive, bindings, groups["docker"], timeout)
        identity = json.dumps([str(original), operation, commit]).encode()
        slot = "case-" + hashlib.sha256(identity).hexdigest()[:36]
        podman_image, fallback = run_nested_checks(profile, groups, slot, archive, bindings, timeout)
        actual_runtime = "vm" if fallback else "container-userns"
        for harness in decisions.values():
            for test, lane in harness["tests"].items():
                if lane == PODMAN_FIRST:
                    harness["tests"][test] = actual_runtime
        tree = subprocess.check_output(["git", "rev-parse", commit + "^{tree}"], text=True).strip()
        return {"version":1, "commit":commit, "fixture_tree":tree, "compiler_runtime":"native-sandbox",
                "compiler":compiler, "cargo_lock_sha256":hashlib.sha256(
                    subprocess.check_output(["git", "show", commit + ":Cargo.lock"])).hexdigest(),
                "completed":{lane:sum(len(names) for _,names in groups[lane]) for lane in LANES},
                "policy_sha256":hashlib.sha256(policy_bytes).hexdigest(), "binaries":bindings["files"],
                "harnesses":decisions, "docker_image":docker_image, "podman_image":podman_image,
                **({"vm_fallback":fallback} if fallback else {}),
                "container_userns_engine":"rootless-podman" if groups["container-userns"] else None,
                "vm_image_sha256":profile["image_sha256"] if groups["vm"] else None}


if __name__ == "__main__":
    config = {}
    if "ASCIN_RELEASE_VM_CONFIG" in os.environ:
        with open(os.environ["ASCIN_RELEASE_VM_CONFIG"], encoding="utf-8") as stream:
            config = json.load(stream)
    if (config.get("image_sha256") or "") != sys.argv[3]:
        raise ValueError("release VM enrollment changed before execution")
    outcome = check_release(config, sys.argv[1], sys.argv[2], sys.argv[4:])
    Path(os.environ["ASCIN_RELEASE_PROOF"]).write_text(json.dumps(outcome), encoding="utf-8")
