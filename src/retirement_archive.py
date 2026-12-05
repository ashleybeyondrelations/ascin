"""Private compressed exact-row backups, verified before database retirement.

Archives are append-only evidence outside SQLite. This module never removes a
backup. Readers hold at most one decoded SQLite row/JSONL record in memory.
"""
import base64
from contextlib import closing
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

from host_journal import durable_json, read_json


VERSION = 1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def checksum(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def private_file(path):
    path = Path(path)
    require(path.is_file() and not path.is_symlink() and not path.stat().st_mode & 0o077,
            "job backup must be a private regular file")
    return path


def sql_value(value):
    if value is None:
        return {"type": "null"}
    if isinstance(value, int):
        return {"type": "integer", "value": str(value)}
    if isinstance(value, float):
        return {"type": "real", "value": value.hex()}
    if isinstance(value, str):
        return {"type": "text", "value": value}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"type": "blob", "value": base64.b64encode(value).decode("ascii")}
    raise ValueError("unsupported SQLite backup value")


def from_sql_value(item):
    kind = item.get("type")
    if kind == "null":
        require(set(item) == {"type"}, "invalid null archive value")
        return None
    require(set(item) == {"type", "value"}, "invalid typed archive value")
    if kind == "integer":
        value = int(item["value"])
        require(-(2**63) <= value < 2**63, "archive integer exceeds SQLite range")
        return value
    if kind == "real":
        value = float.fromhex(item["value"])
        require(not math.isnan(value), "archive contains an unsupported SQLite NaN")
        return value
    if kind == "text":
        require(isinstance(item["value"], str), "invalid archived text")
        return item["value"]
    if kind == "blob":
        return base64.b64decode(item["value"], validate=True)
    raise ValueError("unknown typed archive value")


def row_record(table, rowid, columns, values, action):
    return {"record": "row", "table": table, "rowid": rowid, "action": action,
            "columns": list(columns), "values": [sql_value(value) for value in values]}


def backup_directory(root, preview_sha256, *, reserve_bytes=0):
    root = Path(root).resolve()
    existing = root
    while not existing.exists():
        existing = existing.parent
    require(shutil.disk_usage(existing).free >= reserve_bytes+1024*1024,
            "insufficient free space for private job-backup metadata and configured reserve")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    require(not root.is_symlink() and not root.stat().st_mode & 0o077,
            "job-backup directory must be private")
    return Path(tempfile.mkdtemp(prefix=preview_sha256[:16]+"-", dir=root))


def export_dataset(adapter, directory, *, preview_sha256, jobs, reserve_bytes=0):
    """Let an owning dataset adapter export and round-trip its exact changes."""
    directory = Path(directory)
    require(type(reserve_bytes) is int and reserve_bytes >= 0, "backup free-space reserve must be a nonnegative byte count")
    require(shutil.disk_usage(directory).free >= reserve_bytes+1024*1024,
            "insufficient free space for job-backup metadata and configured reserve")
    name = adapter.label
    require(isinstance(name, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", name), "unsupported dataset backup adapter")
    archive, manifest_path = directory/(name+".jsonl.gz"), directory/(name+".manifest.json")
    require(not archive.exists() and not manifest_path.exists(), "job backup already exists")
    pending = {"version": VERSION, "dataset": name, "state": "incomplete", "jobs": sorted(jobs),
               "preview_sha256": preview_sha256, "archive": archive.name,
               "coverage": "sqlite:"+name, "retention": "preserve; never automatically delete"}
    durable_json(manifest_path, pending)
    stream_hash = hashlib.sha256()
    count, counts, uncompressed, max_line = 0, {}, 0, 0
    # The private directory is created before this file, so no incomplete payload
    # or owner/credential material becomes readable to other local users.
    with archive.open("xb") as raw:
        os.fchmod(raw.fileno(), 0o600)
        with gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0, compresslevel=6) as compressed:
            header = {"record": "schema", "version": VERSION, "dataset": name,
                      "schema": adapter.archive_schema(), "preview_sha256": preview_sha256}
            for record in _with_header(header, adapter.changed_records()):
                line = encoded(record)+b"\n"
                require(shutil.disk_usage(directory).free >= reserve_bytes+len(line)+1024*1024,
                        "insufficient free space to finish verified backup while reserving compact candidate space")
                stream_hash.update(line)
                compressed.write(line)
                uncompressed += len(line)
                max_line = max(max_line, len(line))
                if record["record"] == "row":
                    count += 1
                    key = record["table"]+":"+record["action"]
                    counts[key] = counts.get(key, 0)+1
        raw.flush()
        os.fsync(raw.fileno())
    manifest = {**pending, "state": "exported", "records": count, "counts": counts,
                "archive_bytes": archive.stat().st_size, "archive_sha256": checksum(archive),
                "uncompressed_bytes": uncompressed, "uncompressed_sha256": stream_hash.hexdigest(),
                "max_line_bytes": max_line, "source_schema_sha256": adapter.schema_sha256(),
                "created_ms": int(time.time()*1000)}
    durable_json(manifest_path, manifest)
    descriptor = {"manifest_path": str(manifest_path.resolve()), "manifest_sha256": checksum(manifest_path),
                  "archive_path": str(archive.resolve()), "archive_sha256": manifest["archive_sha256"],
                  "records": count, "coverage": "sqlite:"+name}
    # Independent decompression, typed-value decoding and comparison to a second
    # streaming source read proves the archive can recover every original row.
    verify_dataset_archive(descriptor, expected_preview=preview_sha256,
                           expected_records=adapter.changed_records(), expected_schema=adapter.archive_schema())
    manifest.update(state="verified", round_trip="exact source rows and SQL value types", verified_ms=int(time.time()*1000))
    durable_json(manifest_path, manifest)
    descriptor["manifest_sha256"] = checksum(manifest_path)
    verify_dataset_archive(descriptor, expected_preview=preview_sha256)
    return descriptor


def _with_header(header, rows):
    yield header
    yield from rows


def verify_dataset_archive(descriptor, *, expected_preview=None, expected_records=None, expected_schema=None):
    manifest_path = private_file(descriptor["manifest_path"])
    require(checksum(manifest_path) == descriptor["manifest_sha256"], "job-backup manifest differs from receipt")
    manifest = read_json(manifest_path)
    require(manifest.get("version") == VERSION and manifest.get("state") in ("exported", "verified"),
            "job backup is incomplete or unsupported")
    if expected_records is None:
        require(manifest["state"] == "verified", "job backup has not completed source round-trip verification")
    require(expected_preview is None or manifest["preview_sha256"] == expected_preview, "job backup is for another preview")
    require(Path(manifest["archive"]).name == manifest["archive"], "unsafe job-backup filename")
    archive = private_file(manifest_path.parent/manifest["archive"])
    require(archive.resolve() == Path(descriptor["archive_path"]).resolve(), "job-backup archive path differs")
    require(checksum(archive) == manifest["archive_sha256"] == descriptor["archive_sha256"], "job-backup archive checksum differs")
    require(archive.stat().st_size == manifest["archive_bytes"], "job-backup archive length differs")
    limit = manifest["max_line_bytes"]
    require(isinstance(limit, int) and 0 < limit <= 2**31, "invalid archive record-size bound")
    expected = iter(expected_records) if expected_records is not None else None
    count, counts, length, stream_hash = 0, {}, 0, hashlib.sha256()
    with gzip.open(archive, "rb") as compressed:
        first = True
        while True:
            line = compressed.readline(limit+1)
            if not line:
                break
            require(len(line) <= limit and line.endswith(b"\n"), "job-backup record exceeds verified bound")
            length += len(line)
            require(length <= manifest["uncompressed_bytes"], "job-backup decompressed length exceeds receipt")
            stream_hash.update(line)
            record = json.loads(line)
            if first:
                require(record.get("record") == "schema" and record.get("dataset") == manifest["dataset"]
                        and record.get("preview_sha256") == manifest["preview_sha256"], "job-backup schema header differs")
                if expected_schema is not None:
                    require(record["schema"] == expected_schema, "job-backup source schema round trip differs")
                first = False
                continue
            require(record.get("record") == "row" and record.get("action") in ("remove", "replace"), "invalid job-backup row")
            require(len(record["columns"]) == len(record["values"]), "archived SQL row shape differs")
            for value in record["values"]:
                require(sql_value(from_sql_value(value)) == value, "archived SQL value did not round trip")
            if expected is not None:
                require(record == next(expected, None), "job-backup row differs from original source")
            count += 1
            key = record["table"]+":"+record["action"]
            counts[key] = counts.get(key, 0)+1
    require(not first, "job backup has no schema header")
    require(expected is None or next(expected, None) is None, "job backup omitted original source rows")
    require(count == manifest["records"] == descriptor["records"] and counts == manifest["counts"], "job-backup row counts differ")
    require(length == manifest["uncompressed_bytes"] and stream_hash.hexdigest() == manifest["uncompressed_sha256"],
            "job-backup decompressed checksum differs")
    return manifest


def verify_bundle(bundle, *, expected_preview=None):
    require(bundle.get("version") == VERSION and bundle.get("policy_version") == 2,
            "unsupported job-backup bundle")
    require(bundle.get("verified") is True and bundle.get("datasets"), "job-backup bundle is incomplete")
    require(expected_preview is None or bundle["preview_sha256"] == expected_preview, "job-backup bundle is for another preview")
    for label, descriptor in bundle["datasets"].items():
        manifest = verify_dataset_archive(descriptor, expected_preview=bundle["preview_sha256"])
        require(manifest["dataset"] == label and manifest["jobs"] == bundle["jobs"], "job-backup dataset coverage differs")
    require(sorted(bundle["coverage"]) == sorted("sqlite:"+label for label in bundle["datasets"]), "job-backup coverage differs")
    return {"verified": True, "jobs": bundle["jobs"], "coverage": bundle["coverage"],
            "preview_sha256": bundle["preview_sha256"]}
