"""The file owner's exact-byte backup before explicitly canceled job removal."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import shutil

from retirement_archive import (encoded, export_dataset, row_record, verify_dataset_archive)


def _files(paths):
    result = []
    for value in paths:
        path = Path(value)
        if not path.is_absolute() or path.resolve() != path or path.is_symlink():
            raise ValueError("file backup requires canonical owned paths")
        pending = [path]
        while pending:
            item = pending.pop()
            metadata = item.lstat()
            if stat.S_ISDIR(metadata.st_mode):
                pending.extend(sorted(item.iterdir(), reverse=True))
            elif stat.S_ISREG(metadata.st_mode):
                result.append(item)
            else:
                raise ValueError("file backup refuses symlinks and special objects")
    if len(set(result)) != len(result):
        raise ValueError("overlapping file backup roots")
    return sorted(result)


def _sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class Files:
    def __init__(self, job, paths, cancellation):
        self.job, self.paths = job, [str(Path(path)) for path in paths]
        self.cancellation = cancellation
        self.label = "files-" + hashlib.sha256(job.encode()).hexdigest()[:16]
        self.entries = [{"path": str(path), "bytes": path.stat().st_size, "sha256": _sha(path),
                         "mode": stat.S_IMODE(path.stat().st_mode)} for path in _files(paths)]

    def archive_schema(self):
        return {"owner": "job-files", "job": self.job, "roots": self.paths, "files": self.entries,
                "cancellation_proof": self.cancellation}

    def schema_sha256(self):
        return hashlib.sha256(encoded(self.archive_schema())).hexdigest()

    def changed_records(self):
        number = 0
        for entry in self.entries:
            path = Path(entry["path"])
            if path.stat().st_size != entry["bytes"] or _sha(path) != entry["sha256"]:
                raise ValueError("job file changed during its backup")
            with path.open("rb") as stream:
                offset = 0
                while True:
                    data = stream.read(1024 * 1024)
                    if not data and offset:
                        break
                    number += 1
                    yield row_record("file_bytes", number, ["path", "offset", "bytes"],
                                     [entry["path"], offset, data], "remove")
                    offset += len(data)
                    if not data:
                        break


def export_files(core, job, paths, directory, *, fenced=False, reserve_bytes=0):
    if not fenced:
        raise ValueError("file export requires the owner's maintenance fence")
    if type(reserve_bytes) is not int or reserve_bytes < 0:
        raise ValueError("file backup reserve must be a nonnegative integer")
    with sqlite3.connect(Path(core).resolve().as_uri() + "?mode=ro", uri=True) as db:
        cursor = db.execute("SELECT * FROM cancelled_jobs WHERE job=?", [job])
        proof = cursor.fetchone()
        if proof is None:
            raise ValueError("job files require an explicit job cancellation before retirement backup")
        cancellation = {"core": str(Path(core).resolve()), "columns": [column[0] for column in cursor.description], "values": list(proof)}
    directory = Path(directory).resolve()
    for path in [Path(core).resolve().parent, *map(Path, paths)]:
        if path == directory or path in directory.parents:
            raise ValueError("job backup must be outside the operational dataset and removed paths")
    existing = directory
    while not existing.exists():
        existing = existing.parent
    if shutil.disk_usage(existing).free < reserve_bytes + 1024 * 1024:
        raise ValueError("insufficient free space for file backup while preserving the configured reserve")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    adapter = Files(job, paths, cancellation)
    preview = adapter.schema_sha256()
    descriptor = export_dataset(adapter, directory, preview_sha256=preview, jobs=[job], reserve_bytes=reserve_bytes)
    verify_files(descriptor, job=job)
    return descriptor


def verify_files(descriptor, *, job, path=None):
    manifest = verify_dataset_archive(descriptor)
    if manifest["jobs"] != [job] or not manifest["dataset"].startswith("files-"):
        raise ValueError("file backup belongs to another job or data owner")
    with gzip.open(descriptor["archive_path"], "rb") as stream:
        schema = json.loads(stream.readline(manifest["max_line_bytes"] + 1))["schema"]
    if schema.get("owner") != "job-files" or schema.get("job") != job:
        raise ValueError("file backup owner differs")
    proof = schema.get("cancellation_proof", {})
    if len(proof.get("values", [])) != len(proof.get("columns", [])) or "job" not in proof.get("columns", []) or proof["values"][proof["columns"].index("job")] != job:
        raise ValueError("file backup lacks its original explicit cancellation proof")
    if hashlib.sha256(encoded(schema)).hexdigest() != manifest["source_schema_sha256"]:
        raise ValueError("file backup coverage metadata differs")
    if path is not None:
        path = Path(path)
        if not any(path == Path(root) or Path(root) in path.parents for root in schema["roots"]):
            raise ValueError("file backup does not cover this removed path")
        entries = {entry["path"]: entry for entry in schema["files"]}
        for current in _files([path]):
            entry = entries.get(str(current))
            if entry is None or current.stat().st_size != entry["bytes"] or _sha(current) != entry["sha256"]:
                raise ValueError("file is new or differs from its verified backup")
        for name in ("archive_path", "manifest_path"):
            backup = Path(descriptor[name]).resolve()
            if path == backup or path in backup.parents:
                raise ValueError("file retirement would remove its own backup")
    return {"verified": True, "job": job, "coverage": schema["roots"], "descriptor": descriptor}


def backup_covers(descriptors, job, path):
    for descriptor in descriptors or ():
        try:
            verify_files(descriptor, job=job, path=path)
            return descriptor
        except (OSError, ValueError, KeyError):
            continue
    return None
