# This script runs after migration_snapshot.py in the isolated Python process.
import hashlib
import http.client
import os
import secrets
import selectors
import shutil
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit


def digest(path):
    with path.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verified_artifact(directory, checksum):
    require(len(checksum) == 64 and set(checksum) <= set("0123456789abcdef"),
            "invalid artifact digest")
    path = directory / checksum
    require(digest(path) == checksum, "artifact digest differs: " + checksum)
    return path


def stage_binary(artifacts, manifest, destination):
    checksum = manifest["artifact_sha256"]
    shutil.copy2(verified_artifact(artifacts, checksum), destination)
    require(digest(destination) == checksum, "staged executable digest differs")
    return destination.resolve()


def migrate(binary, database, *options):
    return json.loads(subprocess.check_output(
        [binary, "rehearsal-store", database, *options], timeout=20, text=True,
    ))


def serve_probe(binary, repository, database, folder, *, continue_probe=False, move_database=False):
    # Only the synthetic source-read invocation can be dispatched in this throwaway copy.
    # All original rows stay intact in the separate snapshot used for continuity checks.
    folder.mkdir()
    probe = folder / "coordination.sqlite"
    if move_database:
        # The restored database is already a throwaway copy, not authoritative input.
        database.replace(probe)
    else:
        backup_database(database, probe)
    with closing(sqlite3.connect(probe)) as db, db:
        db.execute(
            "UPDATE calls SET state='rehearsal-held' WHERE state IN ('queued','running') AND id<>?",
            ("migration-probe" if continue_probe else "",),
        )
        tables={row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if "invocation_waits" in tables: db.execute("UPDATE invocation_waits SET state='rehearsal-held' WHERE state IN ('held','released')")
        if "schedules" in tables: db.execute("UPDATE schedules SET active=0")
        if "deliveries" in tables: db.execute("UPDATE deliveries SET outcome='rehearsal-held' WHERE outcome IS NULL")
        if "chain_runs" in tables: db.execute("UPDATE chain_runs SET state='rehearsal-held' WHERE state IN ('ready','waiting')")
        if not continue_probe:
            historical, = db.execute("SELECT id FROM jobs ORDER BY id LIMIT 1").fetchone()
    token = secrets.token_hex(32)
    env = dict(os.environ, ASCIN_TOKEN=token, ASCIN_PORT="0")
    with subprocess.Popen([binary, repository, folder], env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, start_new_session=True) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                require(selector.select(timeout=8), "recovery executable did not start")
            url = urlsplit(process.stdout.readline(512).decode().strip())
            require(url.scheme == "http" and url.hostname == "127.0.0.1" and url.port
                    and not url.path, "recovery executable did not report a loopback listener")

            def get(path):
                client = http.client.HTTPConnection("127.0.0.1", url.port, timeout=2)
                try:
                    client.request("GET", path, headers={"Authorization": "Bearer " + token})
                    response = client.getresponse()
                    require(response.status == 200, f"recovery read returned HTTP {response.status}")
                    return json.loads(response.read(1024 * 1024))
                finally:
                    client.close()

            if not continue_probe:
                require(get("/jobs/" + historical)["id"] == historical, "old release lost historical job")
                return {"historical_job": historical}
            deadline = time.monotonic() + 8
            receipt = get("/invocations/migration-probe")
            while receipt["state"] in ("queued", "running") and time.monotonic() < deadline:
                time.sleep(.05)
                receipt = get("/invocations/migration-probe")
            require(receipt["state"] == "succeeded", "recovery did not complete the acknowledged probe")
            return {"invocation": receipt["id"], "commit": receipt["result"]["commit"]}
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def rehearse(request):
    target, previous = request["target"], request["previous"]
    new_manifest, old_manifest = target["manifest"], previous["manifest"]
    repository, artifacts = Path(request["repository"]), Path(request["artifacts"])
    snapshot = Path(request["snapshot"]).resolve()
    if request.get("private_snapshot"):
        require(snapshot == Path("input.sqlite").resolve(), "private snapshot must be the verifier's input copy")
        original = snapshot
    else:
        original = Path("original.sqlite").resolve()
        backup_database(snapshot, original)
    require(shutil.disk_usage(Path.cwd()).free >= 2 * original.stat().st_size + 128 * 1024 * 1024,
            "insufficient disk space for two disposable recovery copies")
    migrated = Path("rehearsal.sqlite").resolve()
    snapshot_sha256 = digest(original)
    before = snapshot_inventory(original)
    from_schema = before["schema_version"]
    require(before["records"]["workspace"] == [{"path": str(repository)}],
            "snapshot workspace differs from release binding")
    require(from_schema == old_manifest["schema_version"], "snapshot schema differs from previous release")
    releases = [manifest["source"] for manifest in (old_manifest, new_manifest)]
    require(all(source["repository"] == str(repository) for source in releases), "release repository differs")
    pins = release_pins(before["repository_pins"], releases)
    require(pins == [tuple(pin) for pin in request["repository_pins"]], "verified repository pins differ")
    for checksum in before["artifact_sha256s"]:
        verified_artifact(artifacts, checksum)
    for sha in before["transfer_sha256s"]:
        require(len(sha)==64 and set(sha)<=set("0123456789abcdef") and
                digest(artifacts/("import-"+sha))==sha,"imported artifact digest differs")
    new = stage_binary(artifacts, new_manifest, Path("candidate"))
    old = stage_binary(artifacts, old_manifest, Path("previous"))
    backup_database(original, migrated)
    change = migrate(new, migrated)
    require(change["from_schema"] == from_schema and change["to_schema"] == new_manifest["schema_version"],
            "observed migration schema differs from manifest")
    if new_manifest["migrations"]:
        require(change["applied_migrations"] == new_manifest["migrations"],
                "applied migration IDs differ from release manifest")
    after = snapshot_inventory(migrated)
    binding = {"release_id": previous["release_id"], "manifest_sha256": previous["manifest_sha256"],
               "schema_version": old_manifest["schema_version"]}
    patch = verification_patch(new_manifest, binding, request.get("generation"))
    verify_continuity(before, after, patch)

    compatible = from_schema in new_manifest["compatible_from_schemas"]
    recovered = {}
    if not compatible:
        # Restore the retained pre-cutover database while it still has no newer writes.
        restored = Path("restored.sqlite").resolve()
        backup_database(original, restored)
        require(snapshot_inventory(restored) == before, "restored snapshot differs from original")
        old_service = Path("old-service").resolve()
        try:
            recovered["before_write"] = serve_probe(old, repository, restored, old_service, move_database=True)
        finally:
            # Recovery has been observed; retain its receipt, not another full database.
            shutil.rmtree(old_service, ignore_errors=True)

    migrate(new, migrated, "--admit-probe")
    after_write = snapshot_inventory(migrated)
    verify_continuity(after, after_write)
    require(any(row["id"] == "migration-probe" and row["state"] == "queued"
                for row in after_write["records"]["calls"]), "probe was not durably queued")
    recovery_binary = old if compatible else new
    recovered["after_write"] = serve_probe(
        recovery_binary, repository, migrated, Path("recovery-service").resolve(), continue_probe=True,
    )
    require(snapshot_inventory(migrated) == after_write, "recovery probe changed the authoritative rehearsal copy")
    require(digest(original) == snapshot_sha256, "original snapshot changed during rehearsal")
    return {
        **({"migration_patch_sha256": verification_patch_digest(patch)} if patch else {}),
        "release_id": target["release_id"],
        "manifest_sha256": target["manifest_sha256"],
        "artifact_sha256": new_manifest["artifact_sha256"],
        "previous_release": previous["release_id"],
        "previous_manifest_sha256": previous["manifest_sha256"],
        "snapshot": request["source_name"],
        "snapshot_sha256": snapshot_sha256,
        "migration": change,
        "recovery": {"strategy": "compatible-rollback" if compatible else "restore-before-write-forward-after",
                     **recovered},
        "inventory": {"records": {key: len(value) for key, value in before["records"].items()},
                      "queued": sum(row["state"] == "queued" for row in before["records"]["calls"]),
                      "repository_pins": pins, "retained_git_commits": sorted({oid for _, oid in pins}), "artifact_sha256s": before["artifact_sha256s"],
                      "rehearsal_uid": os.geteuid(),
                      "requires_separate_service_identity": True},
    }


def deadline(signum, frame):
    raise TimeoutError("migration rehearsal deadline expired")


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, deadline)
    os.umask(0o077)
    request = json.load(sys.stdin)
    # Bound rehearsal time while allowing retained databases larger than tiny fixtures.
    snapshot_bytes = Path(request["snapshot"]).stat().st_size
    # Migration, pre-write rollback and acknowledged-write recovery each copy it.
    signal.alarm(min(1800, 75 + 3 * snapshot_bytes // (64 * 1024 * 1024)))
    print(json.dumps(rehearse(request)))
