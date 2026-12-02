"""Prepare and check a disposable migration path between exact release records.

Callers supply trusted release records and an offline Git repository. They own
artifact custody and hand the prepared package to the checker as evidence.
Supported paths to schemas 34 and 35 use the registered scripts beginning at schema 32.
"""

from contextlib import closing
from copy import deepcopy
import hashlib
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
from tempfile import TemporaryDirectory


# Bind schema transitions to the stable IDs and paths in store.rs.
_MIGRATIONS = {
    33: ("preflight-artifact.v33", "src/preflight_artifact.sql"),
    34: ("originating-thread.v34", "src/originating_thread.sql"),
    35: ("batch-jobs.v35", "src/batch_jobs.sql"),
}
_VERIFICATION = {
    "continuity": "Version 1 inventory and historical continuity rules.",
    "changes": [
        "For the bound legacy flow.start.v1 receiver operation, add the optional "
        "originating_thread input and retain request as required."
    ],
}
_RECOVERY = (
    "Retain the input snapshot and retry with the exact starting release and a "
    "verified, complete package. Use a new disposable output path."
)
_GIT_OID = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")

# Load the sibling by path so standalone callers can load this helper by path too.
_spec = spec_from_file_location("migration_snapshot", Path(__file__).with_name("migration_snapshot.py"))
_snapshot = module_from_spec(_spec)
_spec.loader.exec_module(_snapshot)


def _require(condition, detail):
    if not condition:
        raise ValueError(detail)


def _verification(start, end):
    verification = deepcopy(_VERIFICATION)
    if start == 32:
        verification["changes"].insert(
            0, "Add the preflight build action bindings for the preflight job type and compile role."
        )
    if start >= 34:
        verification["changes"].clear()
    if end == 35:
        verification["changes"].append("Register the Ascin maintenance batch job and preserve its membership and release manifests.")
    return verification


def _git(repository, *args):
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_NO_REPLACE_OBJECTS="1", GIT_GRAFT_FILE=os.devnull,
               GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
               GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="", GIT_LITERAL_PATHSPECS="1")
    result = subprocess.run(
        ["git", "-C", repository, *args], env=env, stdin=subprocess.DEVNULL,
        capture_output=True, timeout=10,
    )
    if result.returncode:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(f"Git {args[0]} failed: {detail or 'required ancestry or object is missing'}")
    return result.stdout


def _compact_json(value, *, sort_keys):
    return json.dumps(value, sort_keys=sort_keys, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False)


def _manifest_json(record):
    # Preserve the exact digest input across package transports that reorder keys.
    # Published manifests use sorted keys and fixtures can use compact field order.
    for sort_keys in (True, False):
        encoded = _compact_json(record["manifest"], sort_keys=sort_keys)
        if hashlib.sha256(encoded.encode("utf-8")).hexdigest() == record["manifest_sha256"]:
            return encoded
    raise ValueError("release manifest digest mismatch")


def _manifest(record, repository, encoded):
    manifest = record["manifest"]
    _require(record["release_id"].strip(), "release ID is required")
    _require(_SHA256.fullmatch(manifest["artifact_sha256"]), "invalid release artifact digest")
    _require(hashlib.sha256(encoded.encode("utf-8")).hexdigest() == record["manifest_sha256"],
             "release manifest digest mismatch")
    _require(_compact_json(json.loads(encoded), sort_keys=True) == _compact_json(manifest, sort_keys=True),
             "release manifest differs from the digested JSON")
    _require(manifest["source"]["repository"] == repository, "release names a different Git repository")
    return manifest


def _verify_commit(repository, oid):
    _require(_GIT_OID.fullmatch(oid), "a full lowercase Git commit OID is required")
    resolved = _git(repository, "rev-parse", "--verify", f"{oid}^{{commit}}")
    _require(resolved.rstrip() == oid.encode("ascii"), f"Git object is not the specified commit: {oid}")


def _verified_steps(package, repository):
    _require(type(package["version"]) is int and package["version"] == 1,
             "unsupported migration path package version")
    _require(package["repository"] == repository and repository.strip(),
             "package names a different Git repository")
    _require(package["recovery"].strip(), "package recovery instructions are required")
    encoded = package["manifest_json"]
    previous = _manifest(package["previous"], repository, encoded["previous"])
    target = _manifest(package["target"], repository, encoded["target"])
    previous_id = package["previous"]["release_id"]
    _require(package["target"]["release_id"] != previous_id and target["previous_release"] == previous_id,
             "target release must name the exact starting release as its predecessor")
    start, end = previous["schema_version"], target["schema_version"]
    _require(type(start) is int and type(end) is int, "release schemas must be integers")
    _require(32 <= start < end and end in (34,35), f"unsupported migration path {start} to {end}")
    _require(package["verification"] == _verification(start,end), "migration verification rules differ")
    required = [(version, *_MIGRATIONS[version]) for version in range(start + 1, end + 1)]
    expected = {"from_schema": start, "to_schema": end,
                "applied_migrations": [step_id for _, step_id, _ in required]}
    _require(package["expected"] == expected, "expected result differs from the required migration path")
    steps = package["steps"]
    _require(isinstance(steps, list) and len(steps) == len(required),
             "package is missing a required step or contains an extra step")

    commit = package["commit"]
    _verify_commit(repository, commit)
    scripts = []
    for step, (version, step_id, path) in zip(steps, required, strict=True):
        _require((step["id"], step["path"]) == (step_id, path),
                 f"required step {step_id} must appear in order at {path}")
        _require(_SHA256.fullmatch(step["sha256"]), f"invalid SHA-256 for {step_id}")
        entry = _git(repository, "ls-tree", "-z", commit, "--", path)
        header, _, name = entry.partition(b"\t")
        mode, kind, oid = (header.split() if header else (b"", b"", b""))
        _require(name == path.encode("utf-8") + b"\0" and kind == b"blob"
                 and mode in (b"100644", b"100755"),
                 f"required step {step_id} is missing or is not a regular file at {commit}:{path}")
        data = _git(repository, "cat-file", "blob", oid.decode("ascii"))
        _require(hashlib.sha256(data).hexdigest() == step["sha256"],
                 f"committed bytes differ from the declared SHA-256 for {step_id}")
        scripts.append((version, step_id, data.decode("utf-8")))

    _require(target["source"]["commit"] == commit, "package Git commit differs from the target release")
    previous_commit = previous["source"]["commit"]
    if previous_commit != commit:
        _verify_commit(repository, previous_commit)
        _git(repository, "merge-base", "--is-ancestor", previous_commit, commit)
    return scripts, expected


def prepare_package(request):
    """Return a JSON-compatible package after validating its release and Git bindings.

    Request fields are repository, commit, previous, target, steps, expected and
    recovery. Release records carry release_id, manifest_sha256 and manifest.
    Each ordered step carries id, path and sha256. Invalid input raises ValueError.
    """
    try:
        package = deepcopy(request)
        package.update(
            version=1,
            verification=_verification(package["previous"]["manifest"]["schema_version"],
                                       package["target"]["manifest"]["schema_version"]),
            manifest_json={side: _manifest_json(package[side]) for side in ("previous", "target")},
        )
        _verified_steps(package, package["repository"])
        return package
    except (AttributeError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        raise ValueError(f"{error}. {_RECOVERY}") from error


def _apply_steps(database, scripts):
    applied = []
    with closing(sqlite3.connect(database)) as db:
        db.execute("PRAGMA foreign_keys=ON")
        # Keep scripts confined to the disposable SQLite connection.
        db.set_authorizer(
            lambda action, *_: sqlite3.SQLITE_DENY if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH)
            else sqlite3.SQLITE_OK
        )
        for version, step_id, sql in scripts:
            db.executescript(sql)
            observed, = db.execute("PRAGMA user_version").fetchone()
            _require(observed == version, f"step {step_id} left schema {observed}, expected {version}")
            applied.append(step_id)
    return applied


def check_package(request):
    """Verify committed bytes and publish a checked disposable snapshot at a new path.

    Supply repository, package, starting_release (from an independent release
    record), snapshot and destination. The snapshot is opened read-only.
    """
    try:
        package = request["package"]
        _require(request["starting_release"] == package["previous"],
                 "starting release record differs from the package")
        repository = request["repository"]
        scripts, expected = _verified_steps(package, repository)
        snapshot = Path(request["snapshot"]).resolve()
        destination = Path(request["destination"])
        _require(destination.resolve() not in {Path(str(snapshot) + suffix)
                                                for suffix in ("", "-journal", "-wal", "-shm")},
                 "destination would overlap the input snapshot")
        _require(not any(os.path.lexists(str(destination) + suffix)
                         for suffix in ("", "-journal", "-wal", "-shm")),
                 "disposable destination already exists or has SQLite sidecars")
        with TemporaryDirectory(prefix=".migration-path-", dir=destination.parent) as folder:
            staged = Path(folder) / "output.sqlite"
            _snapshot.backup_database(snapshot, staged)
            before = _snapshot.snapshot_inventory(staged)
            _require(before["schema_version"] == expected["from_schema"],
                     "snapshot schema differs from the starting release")
            _require(before["records"]["workspace"] == [{"path": repository}],
                     "snapshot workspace differs from the release repository")
            applied = _apply_steps(staged, scripts)
            after = _snapshot.snapshot_inventory(staged)
            migration = {"from_schema": before["schema_version"], "to_schema": after["schema_version"],
                         "applied_migrations": applied}
            _require(migration == expected, "observed result differs from the required migration path")
            _snapshot.verify_continuity(before, after)
            if migration["from_schema"] == 32:
                job_action = {"job_type": "ascin.preflight.v1", "tool": "coordination.preflight-build.v1",
                              "role": "coordination-source", "operation": "read"}
                agent_action = {"role": "compile.v1", "tool": "coordination.preflight-build.v1"}
                _require(job_action in after["records"]["job_actions"]
                         and agent_action in after["records"]["agent_actions"],
                         "preflight-artifact.v33 did not add the required action bindings")
            if migration["to_schema"] == 35:
                binding = {"receiver":"ascin.coordination","job_type":"ascin_maintenance_batch",
                           "source_set":"ascin.build-sources.v3"}
                _require(binding in after["records"]["receiver_bindings"],
                         "batch-jobs.v35 did not enroll the batch job binding")
            # Publish only the checked copy, without overwriting a concurrent result.
            os.link(staged, destination)
        return {"passed": True, "migration": migration}
    except (AttributeError, KeyError, OSError, TypeError, ValueError,
            sqlite3.Error, subprocess.SubprocessError) as error:
        recovery = _RECOVERY
        if isinstance(request, dict) and isinstance(request.get("package"), dict):
            declared = request["package"].get("recovery")
            if isinstance(declared, str) and declared.strip():
                recovery += " Package instructions: " + declared
        return {"passed": False, "detail": str(error), "recovery": recovery}
