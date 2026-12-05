"""Dataset-owner cancellation backup/removal operations called by Flow.

Core owns provisioning records. Native delivery and relay replay stores export
and remove only their own classified tables, never Core/Flow's private rows.
"""
from contextlib import closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import shutil

from host_journal import maintenance_lock
from retirement_archive import (encoded, export_dataset, row_record, verify_dataset_archive)


TABLES = {
    "native-receiver": {"deliveries", "case_deliveries", "production_observations", "handoff_rehearsals"},
    "thread-relay": {"follow_ups", "owner_deliveries"},
    "callback-inbox": {"notices"},
}
TOMBSTONES = {"retired_job_rows", "retired_deliveries", "retired_owner_notices", "retired_inbox_notices"}


def contracts():
    return {"version": 1, "policy_version": 2, "owners": {
        **{owner: {"provider": "job_data_adapters.operate", "operations": ["preview", "export", "verify", "remove"],
                   "tables": sorted(tables), "backup": "private exact-row gzip JSONL outside SQLite",
                   "remove_after": "explicit cancellation, reconciled effects, verified backup and Core validation boundary"}
           for owner, tables in TABLES.items()},
        "provisioning": {"provider": "core_retirement.CoreRetirementAdapter", "dataset": "sqlite:core",
            "job_data": ["assignments", "assignment_calls", "assignment_context", "assignment_usage", "allowance_pauses"],
            "keep_between_jobs": ["agent_profiles", "agent_roles", "agent_actions", "scoped_roles"],
            "remove_after": "Core's cancellation/verified backup/inactive candidate contract"}}}


def quote(value):
    return '"' + value.replace('"', '""') + '"'


def schema(db):
    return [list(row) for row in db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type,name")]


def _cancellation_scope(core, jobs):
    jobs = sorted(set(jobs))
    if not jobs:
        raise ValueError("explicit canceled jobs are required; no wildcard owner cleanup")
    with closing(sqlite3.connect(Path(core).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        proof = []
        for job in jobs:
            cursor = db.execute("SELECT * FROM cancelled_jobs WHERE job=?", [job])
            row = cursor.fetchone()
            if row is None:
                raise ValueError("owner data requires an explicit job cancellation")
            proof.append({"columns": [column[0] for column in cursor.description], "values": list(row)})
        invocations, issues = set(), set()
        calls = list(db.execute("SELECT id,job,state,tool FROM calls"))
        for identifier, job, state, tool in calls:
            if job in jobs:
                if state not in ("succeeded", "failed", "cancelled", "expired"):
                    raise ValueError("canceled job has unreconciled Core work")
                invocations.add(identifier)
                if tool == "flow.start.v1":
                    issues.add(identifier)
        if "occurrences" in names:
            for identifier, issue in db.execute("SELECT id,issue FROM occurrences"):
                if issue in issues:
                    invocations.add(identifier)
        if "production_batches" in names:
            for identifier, request in db.execute("SELECT id,request FROM production_batches"):
                if json.loads(request).get("batch_job") in jobs:
                    issues.add(identifier)
        if "receiver_attempts" in names:
            for invocation, outcome in db.execute("SELECT invocation,outcome FROM receiver_attempts"):
                if invocation in invocations and outcome is None:
                    raise ValueError("receiver effect still needs acknowledgement or reconciliation")
        if any(identifier in invocations and state not in ("succeeded", "failed", "cancelled", "expired")
               for identifier, _, state, _ in calls):
            raise ValueError("canceled job's role work remains unreconciled")
        return {"jobs": jobs, "invocations": sorted(invocations), "issues": sorted(issues), "cancellation_proof": proof}


class OwnerAdapter:
    def __init__(self, owner, db, scope):
        self.owner, self.label, self.db, self.scope = owner, owner, db, scope
        self.names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        unknown = self.names - TABLES[owner] - TOMBSTONES
        if unknown:
            raise ValueError("unclassified " + owner + " tables: " + ", ".join(sorted(unknown)))
        self.columns = {table: [row[1] for row in db.execute("PRAGMA table_info(" + quote(table) + ")")]
                        for table in sorted(self.names & TABLES[owner])}

    def selected(self, table, row):
        calls, issues, jobs = self.scope["invocations"], self.scope["issues"], self.scope["jobs"]
        if self.owner == "native-receiver":
            if table in ("deliveries", "case_deliveries"):
                selected = row["id"] in calls or row.get("issue") in issues
                if table == "deliveries" and not selected and "case_deliveries" in self.names:
                    selected = self.db.execute("SELECT 1 FROM case_deliveries WHERE id=? AND issue IN (" + ",".join("?" for _ in issues) + ")", [row["id"], *issues]).fetchone() is not None if issues else False
                if selected and table == "case_deliveries" and not self.db.execute(
                        "SELECT 1 FROM deliveries WHERE id=?", [row["id"]]).fetchone():
                    raise ValueError("native delivery still needs reconciliation")
                if selected and table == "deliveries":
                    outcome = json.loads(row["outcome"])
                    after = outcome.get("target_evidence", {}).get("after", {}) if isinstance(outcome, dict) else {}
                    if after.get("pending"):
                        raise ValueError("native target still has an unresolved effect")
                return selected
            if table == "handoff_rehearsals":
                return row["issue"] in issues
            if table == "production_observations":
                selected = row["operation"] in calls or row["batch"] in issues
                if selected and row["receipt"] is None:
                    raise ValueError("native observation remains unresolved")
                return selected
        elif self.owner == "callback-inbox":
            return row["issue"] in issues
        else:
            try:
                content = json.loads(row["content"])
                binding = content[0] if isinstance(content, list) else content
                selected = binding.get("job") in jobs
            except (ValueError, TypeError, AttributeError, KeyError):
                return False  # Unknown/orphan ownership never authorizes removal.
            # Explicit cancellation withdraws future owner questions. Preserve
            # their original queued/uncertain state in the external archive and
            # install an expired identity; never manufacture delivered evidence.
            return selected
        return False

    def archive_schema(self):
        return {"owner": self.owner, "source": schema(self.db), "scope": self.scope,
                "user_version": self.db.execute("PRAGMA user_version").fetchone()[0]}

    def schema_sha256(self):
        return hashlib.sha256(encoded(self.archive_schema())).hexdigest()

    def changed_records(self):
        for table, columns in self.columns.items():
            for raw in self.db.execute("SELECT rowid,* FROM " + quote(table) + " ORDER BY rowid"):
                row = dict(zip(columns, list(raw)[1:]))
                if self.selected(table, row):
                    yield row_record(table, raw[0], columns, list(raw)[1:], "remove")


def _header(descriptor):
    manifest = verify_dataset_archive(descriptor)
    with gzip.open(descriptor["archive_path"], "rb") as stream:
        value = json.loads(stream.readline(manifest["max_line_bytes"] + 1))["schema"]
    if hashlib.sha256(encoded(value)).hexdigest() != manifest["source_schema_sha256"]:
        raise ValueError("owner backup schema or cancellation scope differs")
    return manifest, value


def operate(owner, operation, dataset, core, jobs, *, directory=None, descriptor=None, fenced=False, reserve_bytes=0):
    """Export before Core GC; remove same verified descriptor after its commit boundary.

    Flow must keep all writer services stopped through remove. Removal is one
    owner-local transaction; receipt tombstones make interrupted retries safe.
    """
    if owner not in TABLES:
        raise ValueError("unknown data owner; provisioning delegates to Core's adapter")
    dataset = Path(dataset).resolve(strict=True)
    if operation == "verify":
        manifest, header = _header(descriptor)
        if header["owner"] != owner or manifest["jobs"] != sorted(set(jobs)):
            raise ValueError("owner backup scope differs")
        return {"verified": True, "jobs": manifest["jobs"], "owner": owner, "descriptor": descriptor}
    if operation not in ("preview", "export", "remove"):
        raise ValueError("unknown owner data operation")
    if operation != "preview" and not fenced:
        raise ValueError("owner operation requires fenced writer services")
    scope = _cancellation_scope(core, jobs) if operation != "remove" else _header(descriptor)[1]["scope"]
    if scope["jobs"] != sorted(set(jobs)) or not scope["cancellation_proof"]:
        raise ValueError("owner operation lacks archived explicit cancellation proof")
    with maintenance_lock(Path(str(dataset) + ".lock")), closing(sqlite3.connect(dataset)) as db:
        db.execute("BEGIN IMMEDIATE")
        adapter = OwnerAdapter(owner, db, scope)
        if operation == "preview":
            return {"owner": owner, "jobs": scope["jobs"], "records": sum(1 for _ in adapter.changed_records())}
        if operation == "export":
            directory = Path(directory).resolve()
            if dataset.parent == directory or dataset.parent in directory.parents:
                raise ValueError("owner backup must be outside its operational dataset")
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            return export_dataset(adapter, directory, preview_sha256=adapter.schema_sha256(),
                                  jobs=scope["jobs"], reserve_bytes=reserve_bytes)
        manifest, header = _header(descriptor)
        if header["owner"] != owner:
            raise ValueError("backup belongs to another data owner")
        before_bytes, before_free = dataset.stat().st_size, shutil.disk_usage(dataset.parent).free
        # Decode exact archived rows; an accepted/unrelated/new row can never be
        # guessed from a missing Core mapping after its cancellation retirement.
        from retirement_archive import from_sql_value
        db.execute("CREATE TABLE IF NOT EXISTS retired_job_rows(owner_table TEXT,row_identity TEXT,archive_sha256 TEXT,content_sha256 TEXT,PRIMARY KEY(owner_table,row_identity))")
        if owner == "native-receiver":
            db.execute("CREATE TABLE IF NOT EXISTS retired_deliveries(id TEXT PRIMARY KEY,attempt TEXT,archive_sha256 TEXT NOT NULL)")
        elif owner == "thread-relay":
            db.execute("CREATE TABLE IF NOT EXISTS retired_owner_notices(notice TEXT PRIMARY KEY,archive_sha256 TEXT NOT NULL)")
        else:
            db.execute("CREATE TABLE IF NOT EXISTS retired_inbox_notices(id TEXT PRIMARY KEY,archive_sha256 TEXT NOT NULL)")
        count = 0
        with gzip.open(descriptor["archive_path"], "rb") as stream:
            next(stream)
            for line in stream:
                record = json.loads(line)
                table, columns = record["table"], record["columns"]
                if table not in TABLES[owner] or columns != adapter.columns.get(table):
                    raise ValueError("owner schema changed since backup")
                values = [from_sql_value(value) for value in record["values"]]
                row = dict(zip(columns, values))
                identity = str(row.get("id", row.get("notice", row.get("issue"))))
                content = hashlib.sha256(encoded(record)).hexdigest()
                prior = db.execute("SELECT archive_sha256,content_sha256 FROM retired_job_rows WHERE owner_table=? AND row_identity=?", [table, identity]).fetchone()
                if prior:
                    if tuple(prior) != (descriptor["archive_sha256"], content):
                        raise ValueError("owner retired identity differs from backup")
                    continue
                current = db.execute("SELECT * FROM " + quote(table) + " WHERE rowid=?", [record["rowid"]]).fetchone()
                if current is None or list(current) != values:
                    raise ValueError("owner row changed or disappeared before verified removal")
                if table == "deliveries":
                    db.execute("INSERT INTO retired_deliveries VALUES(?,?,?)", [row["id"], row["attempt"], descriptor["archive_sha256"]])
                elif owner == "thread-relay":
                    db.execute("INSERT OR IGNORE INTO retired_owner_notices VALUES(?,?)", [row["notice"], descriptor["archive_sha256"]])
                elif owner == "callback-inbox":
                    db.execute("INSERT OR IGNORE INTO retired_inbox_notices VALUES(?,?)", [row["id"], descriptor["archive_sha256"]])
                db.execute("INSERT INTO retired_job_rows VALUES(?,?,?,?)", [table, identity, descriptor["archive_sha256"], content])
                db.execute("DELETE FROM " + quote(table) + " WHERE rowid=?", [record["rowid"]])
                count += 1
        db.commit()
        if manifest["records"]:
            db.execute("VACUUM")
        return {"owner": owner, "jobs": scope["jobs"], "removed_records": count,
                "removed_file_bytes": max(0, before_bytes - dataset.stat().st_size),
                "returned_bytes": max(0, shutil.disk_usage(dataset.parent).free - before_free),
                "backup": descriptor, "state": "removed-after-verified-backup"}
