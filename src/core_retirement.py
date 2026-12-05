"""Core-owned cancellation retirement and exact-row backup adapter."""
import hashlib
import json

from retirement_archive import row_record


class CoreRetirementAdapter:
    label = "core"

    def __init__(self, db, selection, observations):
        self.db, self.selection, self.observations = db, selection, observations

    def bind_backup(self, descriptor, cancellation_proofs):
        self.backup_descriptor, self.cancellation_proofs = descriptor, cancellation_proofs

    def archive_schema(self):
        import runtime_data as data
        return {"user_version": self.db.execute("PRAGMA user_version").fetchone()[0],
                "objects": data.schema(self.db),
                "columns": {table: data.columns(self.db, table) for table in sorted(self.selection.names)}}

    def schema_sha256(self):
        import runtime_data as data
        return data.digest(data.schema(self.db))

    def replaces(self, table, row):
        if table == "calls":
            return row.get("id") in self.observations and row.get("tool") == "flow.status.v1"
        if table == "receiver_attempts":
            return row.get("invocation") in self.observations and row.get("outcome") is not None
        return table == "packets" and row.get("cause") in self.observations and row.get("topic") == "result.flow.status.v1"

    def changed_records(self):
        import runtime_data as data
        for table in sorted(self.selection.names):
            cols = data.columns(self.db, table)
            for raw in self.db.execute("SELECT rowid,* FROM " + data.ident(table) + " ORDER BY rowid"):
                action = "remove" if raw[0] not in self.selection.keep[table] else "replace" if self.replaces(table, dict(raw)) else None
                if action:
                    yield row_record(table, raw[0], cols, [raw[c] for c in cols], action)

    def rewrite(self, table, row, outcome_digests, now):
        import runtime_data as data
        retired = None
        if not self.replaces(table, row):
            return row, retired
        if table == "calls":
            row["result"] = data.encode(data.tombstone(row["id"], json.loads(row["result"])))
        elif table == "receiver_attempts":
            invocation = row["invocation"]
            expected_attempt, expected_digest, _ = outcome_digests[invocation]
            data.require(row["attempt"] == expected_attempt, "Core receiver attempt changed before retirement")
            row["outcome"] = data.encode(data.tombstone(invocation, json.loads(row["outcome"])))
            retired = (invocation, expected_attempt, expected_digest, now)
        elif table == "packets":
            body = json.loads(row["body"])
            body["result"] = data.tombstone(row["cause"], body.get("result"))
            row["body"] = data.encode(body)
        return row, retired

    def finish_candidate(self, out, retired, now, jobs):
        import runtime_data as data
        out.execute("""CREATE TABLE IF NOT EXISTS retired_observations(
            invocation TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome_sha256 TEXT NOT NULL,retired_ms INTEGER NOT NULL)""")
        out.executemany("INSERT OR IGNORE INTO retired_observations VALUES(?,?,?,?)", retired)
        out.execute("""CREATE TABLE IF NOT EXISTS retired_call_identities(
            id TEXT PRIMARY KEY,tool TEXT NOT NULL,job TEXT,caller TEXT,
            input_sha256 TEXT NOT NULL,state TEXT NOT NULL,retired_ms INTEGER NOT NULL)""")
        cols = set(data.columns(self.db, "calls"))
        for raw in self.db.execute("SELECT rowid,* FROM calls"):
            if raw[0] in self.selection.keep["calls"]:
                continue
            row = dict(raw)
            original = row["input"] if "input" in cols and row["input"] else "null"
            out.execute("INSERT OR IGNORE INTO retired_call_identities VALUES(?,?,?,?,?,?,?)",
                (row["id"], row["tool"], row.get("job"), row.get("caller"),
                 hashlib.sha256(original.encode()).hexdigest(), row["state"], now))
        out.execute("CREATE TABLE IF NOT EXISTS retired_job_identities(id TEXT PRIMARY KEY,retired_ms INTEGER NOT NULL)")
        out.executemany("INSERT OR IGNORE INTO retired_job_identities VALUES(?,?)", [(job, now) for job in jobs])
