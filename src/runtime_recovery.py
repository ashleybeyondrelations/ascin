"""Export/restore a small signed private runtime kit, independent of old jobs.

Build a runtime-mode candidate first. The kit's database records carry original
authority and policy provenance. A public key selected outside the kit must
authenticate them before restore; a policy projection alone is never imported.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from runtime_data import encode, file_digest, require, source_reference, validate


def private(path):
    path = Path(path)
    require(path.is_file() and not path.is_symlink() and not path.stat().st_mode & 0o077,
            "private recovery input must be a private regular file")
    return path


def _safe_name(name):
    require(isinstance(name, str) and name not in ("", ".", "..") and Path(name).name == name,
            "recovery kit entry must be a simple filename")
    return name


def export(candidate, destination, *, signing_key, source, private_files=None):
    candidate, destination = Path(candidate), Path(destination)
    validate(candidate)
    receipt = json.loads((candidate/"retirement.json").read_text())
    reference = source_reference(source)
    require(receipt["preview"]["mode"] == "runtime", "a recovery kit requires a runtime-only candidate")
    require(not receipt["preview"].get("retained_noncancelled_jobs"),
            "runtime-only recovery still contains noncancelled jobs; explicitly cancel unwanted jobs before retirement")
    require(reference["revision"] and not reference["dirty"], "commit the recovery source before exporting a kit")
    require(receipt["preview"]["source"] == reference, "candidate does not match committed recovery source")
    key = private(signing_key)
    require(not destination.exists(), "recovery kit destination already exists")
    destination.mkdir(mode=0o700)
    try:
        entries = {}
        for item in receipt["candidates"].values():
            name = _safe_name(item["name"])
            shutil.copyfile(candidate/name, destination/name)
            (destination/name).chmod(0o600)
            entries[name] = {"kind": "runtime-database", "sha256": file_digest(destination/name)}
        for name, path in (private_files or {}).items():
            name = _safe_name(name)
            require(name not in entries and name not in ("kit.json", "kit.sig"), "duplicate recovery filename")
            shutil.copyfile(private(path), destination/name)
            (destination/name).chmod(0o600)
            entries[name] = {"kind": "protected-configuration", "sha256": file_digest(destination/name)}
        manifest = {"version": 1, "action": "ascin.runtime-recovery.v1", "source": reference,
                    "core_schema": receipt["preview"]["core_schema"], "candidate_sha256": receipt["candidate_sha256"],
                    "runtime_roots": receipt["preview"]["runtime_roots"], "files": entries,
                    "bootstrap": ["check out the signed source revision", "cargo build --locked --release --bin ascin",
                        "restore this kit with the independently trusted approval public key",
                        "install source-owned launcher/Flow packages; apply protected enrollment configuration",
                        "verify enrollment, permissions, fresh-case admission and callback health"]}
        body = destination/"kit.json"
        body.write_text(encode(manifest)+"\n")
        body.chmod(0o600)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(key),
                        "-in", str(body), "-out", str(destination/"kit.sig")],
                       check=True, capture_output=True, timeout=10)
        (destination/"kit.sig").chmod(0o600)
        return {"source_revision": reference["revision"], "files": len(entries),
                "kit_bytes": sum(p.stat().st_size for p in destination.iterdir()), "signed": True}
    except BaseException:
        shutil.rmtree(destination)
        raise


def restore(kit, destination, *, trusted_public_key, source):
    kit, destination = Path(kit), Path(destination)
    require(not destination.exists(), "restore requires a new inactive destination")
    # Trust comes from the caller's enrolled key, never a replacement in the kit.
    result = subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", str(trusted_public_key),
        "-rawin", "-in", str(kit/"kit.json"), "-sigfile", str(kit/"kit.sig")],
        capture_output=True, timeout=10)
    require(result.returncode == 0, "runtime kit signature is invalid")
    manifest = json.loads((kit/"kit.json").read_text())
    require(manifest["version"] == 1 and manifest["action"] == "ascin.runtime-recovery.v1", "unsupported recovery kit")
    require(source_reference(source) == manifest["source"], "recovery requires the exact clean committed source")
    for name, item in manifest["files"].items():
        _safe_name(name)
        require(private(kit/name) and file_digest(kit/name) == item["sha256"], "recovery kit content differs")
    destination.mkdir(mode=0o700)
    try:
        for name in manifest["files"]:
            shutil.copyfile(kit/name, destination/name)
            (destination/name).chmod(0o600)
        (destination/"recovery.json").write_text(encode({"version": 1, "source": manifest["source"],
            "kit_sha256": file_digest(kit/"kit.json"), "authenticated": True})+"\n")
        (destination/"recovery.json").chmod(0o600)
        return {"source_revision": manifest["source"]["revision"], "files": len(manifest["files"]),
                "authenticated": True, "installed_acceptance": "pending isolated bootstrap/enrollment"}
    except BaseException:
        shutil.rmtree(destination)
        raise


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    verbs = cli.add_subparsers(dest="operation", required=True)
    exporting = verbs.add_parser("export")
    exporting.add_argument("candidate", type=Path)
    exporting.add_argument("destination", type=Path)
    exporting.add_argument("--signing-key", type=Path, required=True)
    exporting.add_argument("--private-file", action="append", default=[], metavar="NAME=PATH")
    restoring = verbs.add_parser("restore")
    restoring.add_argument("kit", type=Path)
    restoring.add_argument("destination", type=Path)
    restoring.add_argument("--trusted-public-key", type=Path, required=True)
    for verb in (exporting, restoring):
        verb.add_argument("--source", type=Path, required=True)
    args = cli.parse_args()
    os.umask(0o077)
    if args.operation == "export":
        files = dict(item.split("=", 1) for item in args.private_file)
        result = export(args.candidate, args.destination, signing_key=args.signing_key, source=args.source, private_files=files)
    else:
        result = restore(args.kit, args.destination, trusted_public_key=args.trusted_public_key, source=args.source)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print("runtime recovery: " + str(error), file=sys.stderr)
        sys.exit(1)
