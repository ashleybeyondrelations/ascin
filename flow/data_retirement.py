"""Flow-owned cancellation selection, exact backups and retired reply rewrites.

Core supplies only its approved cancelled job IDs and retained invocation IDs.
The caller neither knows nor edits Flow's private table ownership rules.
"""
import json

from retirement_archive import row_record


TABLES = set("""issues steps case_fact_inputs replies published_eligibility case_decisions
originating_threads originating_thread_notices originating_thread_outbox active_allowance_pauses
retired_replies compact_status_publications route_overrides owner_delivery_status
owner_delivery_receipts handoff_rehearsals flow_retired_notices mediator_log_outbox""".split())


class FlowRetirementAdapter:
    label = "flow"

    def __init__(self, db, selection, observations):
        self.db, self.selection, self.observations = db, selection, observations

    @staticmethod
    def holds(db, cancelled_jobs):
        # Explicit authenticated cancellation withdraws future owner questions.
        # Preserve the exact original uncertain state in the verified archive and
        # a small expired guard; do not relabel it delivered or hold whole cases.
        # Substantive admitted effects remain the owning receiver/Core's hold.
        return []

    def bind_backup(self, descriptor, cancellation_proofs):
        self.backup_descriptor, self.cancellation_proofs = descriptor, cancellation_proofs

    @staticmethod
    def reference_payloads(db, selection):
        import runtime_data as data
        if "steps" in data.tables(db):
            for row in db.execute("SELECT rowid,input,result FROM steps"):
                if row[0] in selection.keep["steps"]:
                    yield row[1]
                    yield row[2]

    @classmethod
    def plan(cls, db, *, mode, cancelled_jobs, retained_invocations, observations):
        import runtime_data as data
        data.require(not data.tables(db) - TABLES, "unclassified Flow tables: " + ", ".join(sorted(data.tables(db) - TABLES)))
        selected = data.Selection(db)
        selected.all()
        if mode != "status":
            remove = {r[0] for r in db.execute("SELECT id,job FROM issues") if r[1] in cancelled_jobs} if "issues" in selected.names else set()
            for table in selected.names:
                if table == "flow_retired_notices":
                    # These compact replay guards outlive their canceled issue.
                    # They are runtime state, not another copy of case history.
                    continue
                cols = data.columns(db, table)
                owner = "id" if table == "issues" else "issue" if "issue" in cols else None
                if owner:
                    selected.keep[table] = {r[0] for r in db.execute("SELECT rowid," + data.ident(owner) + " FROM " + data.ident(table)) if r[1] not in remove}
            if "replies" in selected.names:
                # An unrecognized/orphan reply has no proved canceled owner.
                # Preserve it instead of guessing that absent Core means expired.
                selected.keep["replies"] = {r[0] for r in db.execute("SELECT rowid,id FROM replies") if r[1] not in retained_invocations.get("retired", set())}
            if "originating_thread_outbox" in selected.names:
                removed_packets = {r[1] for r in db.execute("SELECT rowid,packet FROM originating_thread_outbox") if r[0] not in selected.keep["originating_thread_outbox"]}
                for table in ("owner_delivery_status", "owner_delivery_receipts"):
                    if table in selected.names:
                        selected.keep[table] = {r[0] for r in db.execute("SELECT rowid,packet FROM " + data.ident(table)) if r[1] not in removed_packets}
        return cls(db, selected, observations)

    @staticmethod
    def notice_guard_counts(db, selection):
        """Predict INSERT OR IGNORE additions independently of candidate writes."""
        existing = set()
        kept = selection.keep.get("flow_retired_notices", set())
        if "flow_retired_notices" in selection.names:
            existing = {row[1] for row in db.execute("SELECT rowid,packet FROM flow_retired_notices") if row[0] in kept}
        incoming = set()
        if "originating_thread_outbox" in selection.names:
            incoming = {row[1] for row in db.execute("SELECT rowid,packet FROM originating_thread_outbox")
                        if row[0] not in selection.keep["originating_thread_outbox"]}
        return {"keep": len(kept), "remove": 0, "add": len(incoming-existing)}

    def archive_schema(self):
        import runtime_data as data
        return {"user_version": self.db.execute("PRAGMA user_version").fetchone()[0],
                "objects": data.schema(self.db),
                "columns": {table: data.columns(self.db, table) for table in sorted(self.selection.names)}}

    def schema_sha256(self):
        import runtime_data as data
        return data.digest(data.schema(self.db))

    def replaces(self, table, row):
        return table == "replies" and row.get("id") in self.observations and row.get("outcome") is not None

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
        if not self.replaces(table, row):
            return row, None
        invocation = row["id"]
        expected_attempt, expected_digest, semantic_digest = outcome_digests[invocation]
        original = json.loads(row["outcome"])
        data.require(row["attempt"] == expected_attempt and data.digest(original) == semantic_digest,
                     "Core/Flow receiver attempt or outcome differs; reconcile before retiring")
        row["outcome"] = data.encode(data.tombstone(invocation, original))
        return row, (invocation, expected_attempt, expected_digest, now)

    def finish_candidate(self, out, retired, now, jobs):
        import runtime_data as data
        out.execute("""CREATE TABLE IF NOT EXISTS retired_replies(
            id TEXT PRIMARY KEY,attempt TEXT NOT NULL,outcome_sha256 TEXT NOT NULL,retired_ms INTEGER NOT NULL)""")
        out.executemany("INSERT OR IGNORE INTO retired_replies VALUES(?,?,?,?)", retired)
        out.execute("""CREATE TABLE IF NOT EXISTS flow_retired_notices(
            packet TEXT PRIMARY KEY,issue TEXT NOT NULL,job TEXT NOT NULL,delivery_job TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state='expired-on-job-cancel'),retired_ms INTEGER NOT NULL,
            cancellation_sha256 TEXT NOT NULL,backup TEXT NOT NULL)""")
        if {"issues", "originating_thread_outbox"} <= self.selection.names:
            owners = {r[0]: r[1] for r in self.db.execute("SELECT id,job FROM issues")}
            for row in self.db.execute("SELECT rowid,packet,issue,job FROM originating_thread_outbox"):
                if row[0] in self.selection.keep["originating_thread_outbox"]:
                    continue
                job = owners.get(row[2])
                data.require(job in jobs and job in self.cancellation_proofs,
                             "owner notice retirement requires exact authenticated cancellation provenance")
                out.execute("INSERT OR IGNORE INTO flow_retired_notices VALUES(?,?,?,?,?,?,?,?)",
                    (row[1], row[2], job, row[3], "expired-on-job-cancel", now,
                     self.cancellation_proofs[job], data.encode(self.backup_descriptor)))
