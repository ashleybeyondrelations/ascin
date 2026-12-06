"""Bounded fixtures for inactive retirement, authority retention and clean recovery."""
from contextlib import closing
import gzip
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT/"src"))
import runtime_data as data
import runtime_recovery as recovery
import retirement_archive as archive


def fixture(root):
    core, flow = root/"core.sqlite", root/"flow.sqlite"
    with closing(sqlite3.connect(core)) as db:
        db.executescript("""
            PRAGMA user_version=48;
            CREATE TABLE workspace(path TEXT NOT NULL);
            CREATE TABLE tools(id TEXT PRIMARY KEY,definition TEXT NOT NULL);
            CREATE TABLE participants(id TEXT PRIMARY KEY,role TEXT NOT NULL,token_sha256 TEXT NOT NULL);
            CREATE TABLE jobs(id TEXT PRIMARY KEY,owner TEXT REFERENCES participants(id));
            CREATE TABLE calls(id TEXT PRIMARY KEY,tool TEXT REFERENCES tools(id),job TEXT REFERENCES jobs(id),
                caller TEXT,state TEXT,input TEXT,result TEXT);
            CREATE TABLE packets(position INTEGER PRIMARY KEY,cause TEXT REFERENCES calls(id),job TEXT REFERENCES jobs(id),topic TEXT,body TEXT,id TEXT);
            CREATE TABLE deliveries(packet INTEGER REFERENCES packets(position),outcome TEXT);
            CREATE TABLE receiver_attempts(invocation TEXT PRIMARY KEY REFERENCES calls(id),attempt TEXT,outcome TEXT);
            CREATE TABLE cancelled_jobs(job TEXT PRIMARY KEY REFERENCES jobs(id),actor TEXT);
            CREATE TABLE tool_revisions(id TEXT PRIMARY KEY REFERENCES calls(id),candidate TEXT REFERENCES calls(id));
            CREATE TABLE tool_bindings(receiver TEXT,revision TEXT REFERENCES tool_revisions(id),activation TEXT REFERENCES calls(id));
            CREATE TABLE retired_call_identities(id TEXT PRIMARY KEY,tool TEXT NOT NULL,job TEXT,caller TEXT,input_sha256 TEXT NOT NULL,state TEXT NOT NULL,retired_ms INTEGER NOT NULL);
        """)
        db.execute("INSERT INTO workspace VALUES(?)", (str(root),))
        db.executemany("INSERT INTO tools VALUES(?,?)", [(t, data.encode({"id": t})) for t in ("flow.start.v1", "flow.status.v1", "probe.echo.v1")])
        db.execute("INSERT INTO participants VALUES('owner','owner-role','private-hash')")
        db.executemany("INSERT INTO jobs VALUES(?,'owner')", [("old",), ("active",)])
        payload = data.encode({"kind": "batch", "state": "waiting", "history": ["x"*1024]*160})
        for index in range(4):
            name = "status-" + str(index)
            db.execute("INSERT INTO calls VALUES(?,'flow.status.v1','active','participant:owner','succeeded',?,?)", (name, '{"issue":"case"}', payload))
            db.execute("INSERT INTO receiver_attempts VALUES(?,?,?)", (name, "attempt-"+str(index), payload))
            db.execute("INSERT INTO packets VALUES(?,?,'active','result.flow.status.v1',?,?)", (index+1, name, data.encode({"invocation":name, "result":json.loads(payload), "state":"succeeded"}), "result:"+name))
        db.execute("INSERT INTO calls VALUES('source-candidate','probe.echo.v1','old','participant:owner','succeeded','{}','{}')")
        db.execute("INSERT INTO calls VALUES('selected-revision','probe.echo.v1','old','participant:owner','succeeded','{}','{}')")
        db.execute("INSERT INTO calls VALUES('unneeded-old','probe.echo.v1','old','participant:owner','succeeded','{}','{}')")
        db.execute("INSERT INTO calls VALUES('active-proof','probe.echo.v1','active','participant:owner','succeeded','{\"evidence\":[\"status-0\"]}','{}')")
        db.execute("INSERT INTO tool_revisions VALUES('selected-revision','source-candidate')")
        db.execute("INSERT INTO tool_bindings VALUES('reusable','selected-revision','selected-revision')")
        db.execute("INSERT INTO cancelled_jobs VALUES('old','participant:owner')")
        db.commit()
    with closing(sqlite3.connect(flow)) as db:
        db.executescript("""
            CREATE TABLE issues(id TEXT PRIMARY KEY,job TEXT,state TEXT);
            CREATE TABLE steps(issue TEXT,position INTEGER,input TEXT,result TEXT);
            CREATE TABLE replies(id TEXT PRIMARY KEY,attempt TEXT,outcome TEXT);
            CREATE TABLE originating_threads(issue TEXT PRIMARY KEY REFERENCES issues(id),enrollment TEXT);
            CREATE TABLE originating_thread_outbox(packet TEXT PRIMARY KEY,issue TEXT REFERENCES issues(id),job TEXT,sent INTEGER);
            INSERT INTO issues VALUES('old-case','old','cancelled'),('case','active','accepted');
            INSERT INTO steps VALUES('old-case',1,'{}','{}'),('case',1,'{}','{}');
            INSERT INTO originating_threads VALUES('case','{"origin":"signed-owner"}');
        """)
        for index in range(4):
            db.execute("INSERT INTO replies VALUES(?,?,?)", ("status-"+str(index), "attempt-"+str(index), payload))
        db.commit()
    return core, flow


class RetirementTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.core, self.flow = fixture(self.root)

    def tearDown(self):
        self.temporary.cleanup()

    def build(self, mode="status", **options):
        preview = data.preview(self.core, self.flow, mode=mode, **options)
        dest = self.root/"candidate"
        receipt = data.build(self.core, self.flow, dest, mode=mode, expected_preview=preview["preview_sha256"], **options)
        return dest, receipt

    def cancel(self, job="active"):
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("INSERT OR IGNORE INTO cancelled_jobs VALUES(?,'participant:owner')", (job,))
            db.commit()

    def test_status_retires_four_copies_preserves_pins_and_retry_digest(self):
        self.cancel()
        before = data.file_digest(self.core), data.file_digest(self.flow)
        dest, receipt = self.build()
        self.assertEqual(receipt["preview"]["retire_status_observations"], 2)
        self.assertEqual(before, (data.file_digest(self.core), data.file_digest(self.flow)))
        with closing(sqlite3.connect(dest/"coordination.sqlite")) as db:
            original = json.loads(sqlite3.connect(self.core).execute("SELECT result FROM calls WHERE id='status-1'").fetchone()[0])
            marker = json.loads(db.execute("SELECT result FROM calls WHERE id='status-1'").fetchone()[0])
            self.assertTrue(marker["retired"])
            self.assertEqual(marker["kind"], "batch")
            self.assertEqual(db.execute("SELECT outcome_sha256 FROM retired_observations WHERE invocation='status-1'").fetchone()[0], data.digest(original))
            self.assertGreater(len(db.execute("SELECT result FROM calls WHERE id='status-0'").fetchone()[0]), 100000)
            self.assertGreater(len(db.execute("SELECT result FROM calls WHERE id='status-3'").fetchone()[0]), 100000)
            self.assertTrue(json.loads(db.execute("SELECT body FROM packets WHERE cause='status-1'").fetchone()[0])["result"]["retired"])
            self.assertTrue(json.loads(db.execute("SELECT outcome FROM receiver_attempts WHERE invocation='status-1'").fetchone()[0])["retired"])
        with closing(sqlite3.connect(dest/"flow.sqlite")) as db:
            self.assertTrue(json.loads(db.execute("SELECT outcome FROM replies WHERE id='status-1'").fetchone()[0])["retired"])
        self.assertEqual(data.validate(dest)["integrity"], "ok")
        self.assertLess(sum(v["bytes"] for v in receipt["candidates"].values()), self.core.stat().st_size+self.flow.stat().st_size)
        self.assertTrue(archive.verify_bundle(receipt["backup"])["verified"])
        originals = {}
        for label, descriptor in receipt["backup"]["datasets"].items():
            with gzip.open(descriptor["archive_path"], "rt") as stream:
                for line in stream:
                    row = json.loads(line)
                    if row["record"] == "row" and row["table"] in ("calls", "packets", "receiver_attempts", "replies"):
                        values = dict(zip(row["columns"], map(archive.from_sql_value, row["values"])))
                        key = values.get("id") if row["table"] in ("calls", "replies") else values.get("invocation") if row["table"] == "receiver_attempts" else values.get("cause")
                        if key == "status-1":
                            originals[(label, row["table"])] = values
        self.assertEqual(len(originals), 4)
        self.assertGreater(len(originals[("core", "calls")]["result"]), 100000)
        self.assertEqual(originals[("core", "calls")]["result"], originals[("flow", "replies")]["outcome"])

    def test_runtime_keeps_binding_provenance_without_case_graph(self):
        self.cancel()
        dest, receipt = self.build("runtime")
        with closing(sqlite3.connect(dest/"coordination.sqlite")) as db:
            self.assertEqual({r[0] for r in db.execute("SELECT id FROM calls")}, {"selected-revision", "source-candidate"})
            self.assertIsNotNone(db.execute("SELECT 1 FROM retired_call_identities WHERE id='unneeded-old'").fetchone())
            self.assertEqual(db.execute("SELECT token_sha256 FROM participants").fetchone()[0], "private-hash")
            self.assertEqual(db.execute("SELECT actor FROM cancelled_jobs WHERE job='old'").fetchone()[0], "participant:owner")
            self.assertIsNotNone(db.execute("SELECT 1 FROM retired_job_identities WHERE id='old'").fetchone())
        with closing(sqlite3.connect(dest/"flow.sqlite")) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM issues").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM replies").fetchone()[0], 0)
        data.validate(dest)

    def test_cross_job_consumer_keeps_exact_receipt_and_retry(self):
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("UPDATE calls SET input='{\"evidence\":[\"unneeded-old\"]}' WHERE id='active-proof'")
            db.execute("INSERT INTO receiver_attempts VALUES('unneeded-old','old-attempt','{\"exact\":true}')")
            db.commit()
        dest, _ = self.build("lifecycle")
        with closing(sqlite3.connect(dest/"coordination.sqlite")) as db:
            self.assertEqual(db.execute("SELECT result FROM calls WHERE id='unneeded-old'").fetchone()[0], '{}')
            self.assertEqual(db.execute("SELECT outcome FROM receiver_attempts WHERE invocation='unneeded-old'").fetchone()[0], '{"exact":true}')
            self.assertEqual(db.execute("SELECT actor FROM cancelled_jobs WHERE job='old'").fetchone()[0], 'participant:owner')
        data.validate(dest)

    def test_float_replay_digest_uses_original_core_wire_bytes(self):
        self.cancel()
        core_wire, flow_wire = '{"value":0.00001}', '{"value":1e-05}'
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("UPDATE receiver_attempts SET outcome=? WHERE invocation='status-1'", (core_wire,))
            db.execute("UPDATE calls SET result=? WHERE id='status-1'", (core_wire,))
            db.commit()
        with closing(sqlite3.connect(self.flow)) as db:
            db.execute("UPDATE replies SET outcome=? WHERE id='status-1'", (flow_wire,))
            db.commit()
        dest, _ = self.build()
        import hashlib
        expected = hashlib.sha256(core_wire.encode()).hexdigest()
        self.assertNotEqual(expected, data.digest(json.loads(core_wire)))
        for name, table, key in (("coordination.sqlite", "retired_observations", "invocation"), ("flow.sqlite", "retired_replies", "id")):
            with closing(sqlite3.connect(dest/name)) as db:
                self.assertEqual(db.execute("SELECT outcome_sha256 FROM " + table + " WHERE " + key + "='status-1'").fetchone()[0], expected)

    def test_lifecycle_removes_only_released_job_and_preserves_active_callbacks(self):
        dest, receipt = self.build("lifecycle")
        self.assertEqual(receipt["preview"]["retire_jobs"], ["old"])
        with closing(sqlite3.connect(dest/"coordination.sqlite")) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM calls WHERE id='unneeded-old'").fetchone())
            self.assertIsNotNone(db.execute("SELECT 1 FROM calls WHERE id='active-proof'").fetchone())
        with closing(sqlite3.connect(dest/"flow.sqlite")) as db:
            self.assertEqual(list(db.execute("SELECT id FROM issues")), [("case",)])
            self.assertEqual(db.execute("SELECT enrollment FROM originating_threads").fetchone()[0], '{"origin":"signed-owner"}')
        data.validate(dest)

    def test_closed_membership_does_not_resurrect_canceled_case_through_draft_fk(self):
        with closing(sqlite3.connect(self.core)) as db,db:
            db.executescript("""
                CREATE TABLE production_eligibility(issue TEXT PRIMARY KEY REFERENCES calls(id));
                CREATE TABLE batch_drafts(job TEXT PRIMARY KEY REFERENCES jobs(id),attempt TEXT);
                CREATE TABLE batch_placements(issue TEXT REFERENCES production_eligibility(issue),
                    job TEXT REFERENCES batch_drafts(job),revision INTEGER,removed_revision INTEGER);
                CREATE TABLE batch_deferrals(job TEXT REFERENCES batch_drafts(job),revision INTEGER,
                    issue TEXT REFERENCES production_eligibility(issue),reason TEXT,next_owner TEXT);
                CREATE TABLE batch_member_manifests(job TEXT,placement_revision INTEGER,
                    issue TEXT REFERENCES calls(id),manifest TEXT);
                INSERT INTO production_eligibility VALUES('unneeded-old');
                INSERT INTO batch_drafts VALUES('active',NULL);
                INSERT INTO batch_placements VALUES('unneeded-old','active',1,2);
                INSERT INTO batch_deferrals VALUES('active',2,'unneeded-old','Owner discarded recovered source.','Discard');
                INSERT INTO batch_member_manifests VALUES('active',1,'unneeded-old','{}');
            """)
        dest,_=self.build('lifecycle')
        with closing(sqlite3.connect(dest/'coordination.sqlite')) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM calls WHERE id='unneeded-old'").fetchone())
            self.assertEqual(db.execute('SELECT count(*) FROM batch_placements').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT count(*) FROM batch_deferrals').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT count(*) FROM batch_member_manifests').fetchone()[0],0)
            self.assertEqual(db.execute("SELECT job FROM batch_drafts").fetchone()[0],'active')
            self.assertIsNotNone(db.execute("SELECT 1 FROM calls WHERE id='active-proof'").fetchone())
        data.validate(dest)

    def test_pruning_keeps_cancelled_batch_reservations_and_source_decisions_until_reconciled(self):
        detail = "selected issue cancelled before production dispatch"
        cases = [
            ("cancelled-publication", {"cancelled_publication": {"held": True}}),
            ("rejected", {"cancelled_preparation": {"held": True}}),
            ("rejected", {"publish": {"id": "active-proof"}}),
            ("rejected", {"accept_combined": {"report": "active-proof"}}),
            ("rejected", {"prepare": {"id": "active-proof"}}),
            ("recovered", {"source_disposition": {"deltas": {"delta-one": {"status": "unresolved"}}}}),
        ]
        for index, (stage, proof) in enumerate(cases):
            with self.subTest(stage=stage, proof=proof):
                root = self.root / str(index)
                root.mkdir()
                core, flow = fixture(root)
                request = {"batch_job": "batch-job", "expected_main": "b" * 40}
                members = [{"issue": "unneeded-old"}]
                with closing(sqlite3.connect(core)) as db, db:
                    db.executescript("""
                        CREATE TABLE production_batches(id TEXT PRIMARY KEY,request TEXT,members TEXT,stage TEXT,proof TEXT,detail TEXT);
                        INSERT INTO jobs VALUES('batch-job','owner'),('other-cancelled','owner');
                        INSERT INTO cancelled_jobs VALUES('batch-job','participant:owner'),('other-cancelled','participant:owner');
                        INSERT INTO calls VALUES('other-old','probe.echo.v1','other-cancelled','participant:owner','succeeded','{}','{}');
                    """)
                    db.execute("INSERT INTO production_batches VALUES('held',?,?,?,?,?)",
                               (data.encode(request), data.encode(members), stage, data.encode(proof), detail))
                for mode in ("lifecycle", "runtime"):
                    with self.assertRaisesRegex(ValueError, "holds"):
                        data.preview(core, flow, mode=mode, retire_jobs=["batch-job"])
                before = data.file_digest(core), data.file_digest(flow)
                preview = data.preview(core, flow, mode="lifecycle")
                candidate = root / "held-candidate"
                data.build(core, flow, candidate, mode="lifecycle", expected_preview=preview["preview_sha256"])
                self.assertEqual(before, (data.file_digest(core), data.file_digest(flow)))
                with closing(sqlite3.connect(candidate / "coordination.sqlite")) as db:
                    retained = db.execute("SELECT request,members,stage,proof,detail FROM production_batches WHERE id='held'").fetchone()
                    self.assertEqual(retained, (data.encode(request), data.encode(members), stage, data.encode(proof), detail))
                    self.assertIsNotNone(db.execute("SELECT 1 FROM jobs WHERE id='batch-job'").fetchone())
                    self.assertIsNotNone(db.execute("SELECT 1 FROM calls WHERE id='unneeded-old'").fetchone())
                    self.assertIsNone(db.execute("SELECT 1 FROM calls WHERE id='other-old'").fetchone())
                data.validate(candidate)
                resolved = {**proof, "cancelled_publication": {"held": False},
                            "cancelled_preparation": {"held": False}}
                if stage == "recovered":
                    resolved["source_disposition"] = {"deltas": {"delta-one": {"status": "resolved"}}}
                with closing(sqlite3.connect(core)) as db, db:
                    db.execute("UPDATE production_batches SET stage=?,proof=?",
                               ("recovered" if stage == "recovered" else "rejected", data.encode(resolved)))
                preview = data.preview(core, flow, mode="lifecycle")
                self.assertIn("batch-job", preview["retire_jobs"])
                candidate = root / "resolved-candidate"
                data.build(core, flow, candidate, mode="lifecycle", expected_preview=preview["preview_sha256"])
                with closing(sqlite3.connect(candidate / "coordination.sqlite")) as db:
                    self.assertIsNone(db.execute("SELECT 1 FROM production_batches WHERE id='held'").fetchone())
                    self.assertIsNone(db.execute("SELECT 1 FROM calls WHERE id='unneeded-old'").fetchone())
                    self.assertIsNotNone(db.execute("SELECT 1 FROM calls WHERE id='active-proof'").fetchone())
                data.validate(candidate)

    def test_pending_effect_and_stale_preview_fail_without_source_change(self):
        first = data.preview(self.core, self.flow)
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("UPDATE calls SET state='remote-running' WHERE id='active-proof'")
            db.commit()
        with self.assertRaisesRegex(ValueError, "changed"):
            data.build(self.core, self.flow, self.root/"stale", expected_preview=first["preview_sha256"])
        self.cancel()
        with self.assertRaisesRegex(ValueError, "holds"):
            data.preview(self.core, self.flow, mode="runtime", retire_jobs=["active"])
        self.assertFalse((self.root/"held").exists())

    def test_unknown_schema_and_pending_delivery_require_classification(self):
        self.cancel()
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("INSERT INTO deliveries VALUES(2,NULL)")
            db.commit()
        self.assertEqual(data.preview(self.core, self.flow)["retire_status_observations"], 1)
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("CREATE TABLE future_authority(secret TEXT)")
        with self.assertRaisesRegex(ValueError, "unclassified"):
            data.preview(self.core, self.flow)

    def test_signed_private_recovery_rejects_projection_or_tampered_authority(self):
        self.cancel()
        source = self.root/"source"
        subprocess.run(["git", "init", "-q", str(source)], check=True)
        subprocess.run(["git", "-C", str(source), "-c", "user.name=Fixture", "-c", "user.email=fixture@localhost", "-c", "commit.gpgsign=false", "commit", "-qm", "Source", "--allow-empty"], check=True)
        dest, _ = self.build("runtime", source=source)
        key, public = self.root/"approval.key", self.root/"approval.pub"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(key)], check=True, capture_output=True)
        key.chmod(0o600)
        subprocess.run(["openssl", "pkey", "-in", str(key), "-pubout", "-out", str(public)], check=True, capture_output=True)
        secret = self.root/"service.token"
        secret.write_text("fixture-private-token")
        secret.chmod(0o600)
        kit = self.root/"kit"
        recovery.export(dest, kit, signing_key=key, source=source, private_files={"service.token":secret})
        restored = self.root/"restored"
        result = recovery.restore(kit, restored, trusted_public_key=public, source=source)
        self.assertTrue(result["authenticated"])
        self.assertEqual((restored/"service.token").read_text(), "fixture-private-token")
        with closing(sqlite3.connect(kit/"coordination.sqlite")) as db:
            db.execute("UPDATE participants SET token_sha256='forged'")
            db.commit()
        with self.assertRaisesRegex(ValueError, "differs"):
            recovery.restore(kit, self.root/"forged", trusted_public_key=public, source=source)
        self.assertFalse((self.root/"forged").exists())

    def test_every_mode_preserves_noncancelled_jobs_and_status_payloads(self):
        original = {}
        for label, path in (("core", self.core), ("flow", self.flow)):
            with closing(sqlite3.connect(path)) as db:
                original[label] = {table: list(db.execute("SELECT * FROM " + table)) for table in
                    (("calls", "receiver_attempts", "packets") if label == "core" else ("issues", "steps", "replies", "originating_threads"))}
        for mode in ("status", "lifecycle", "runtime"):
            with self.subTest(mode=mode):
                preview = data.preview(self.core, self.flow, mode=mode)
                self.assertEqual(preview["retire_status_observations"], 0)
                self.assertIn("active", preview["retained_noncancelled_jobs"])
                dest = self.root/("noncancelled-"+mode)
                data.build(self.core, self.flow, dest, mode=mode, expected_preview=preview["preview_sha256"])
                for label, name in (("core", "coordination.sqlite"), ("flow", "flow.sqlite")):
                    with closing(sqlite3.connect(dest/name)) as db:
                        for table, rows in original[label].items():
                            for row in rows:
                                # Only records owned by the separately canceled
                                # old job may disappear in lifecycle/runtime mode.
                                if table == "calls" and row[2] != "active":
                                    continue
                                if table in ("issues", "steps") and row[0] == "old-case":
                                    continue
                                self.assertIn(row, list(db.execute("SELECT * FROM " + table)))
                data.validate(dest)
        with self.assertRaisesRegex(ValueError, "explicit cancellation"):
            data.preview(self.core, self.flow, mode="runtime", retire_jobs=["active"])

    def test_backup_failure_never_creates_candidate_or_modifies_source(self):
        self.cancel()
        preview = data.preview(self.core, self.flow)
        original = data.file_digest(self.core), data.file_digest(self.flow)
        with mock.patch.object(archive, "verify_dataset_archive", side_effect=ValueError("fixture backup verification failure")):
            with self.assertRaisesRegex(ValueError, "backup verification"):
                data.build(self.core, self.flow, self.root/"failed-candidate", expected_preview=preview["preview_sha256"])
        self.assertFalse((self.root/"failed-candidate").exists())
        self.assertEqual(original, (data.file_digest(self.core), data.file_digest(self.flow)))
        self.assertTrue(list((self.root/"job-backups").glob("*/core.jsonl.gz")))

    def test_configured_disk_floor_is_additional_to_candidate_budget(self):
        self.cancel()
        preview = data.preview(self.core, self.flow)
        original = data.file_digest(self.core), data.file_digest(self.flow)
        floor = 2*1024**3
        usage = type("Usage", (), {"free": preview["temporary_peak_additional_bytes"]+floor-1})()
        with mock.patch.object(data.shutil, "disk_usage", return_value=usage):
            with self.assertRaisesRegex(ValueError, "configured reserve"):
                data.build(self.core, self.flow, self.root/"budget-held", expected_preview=preview["preview_sha256"], reserve_bytes=floor)
        self.assertFalse((self.root/"budget-held").exists())
        self.assertEqual(original, (data.file_digest(self.core), data.file_digest(self.flow)))

    def test_verified_backup_is_required_again_before_cutover(self):
        self.cancel()
        dest, receipt = self.build()
        path = Path(receipt["backup"]["datasets"]["core"]["archive_path"])
        path.write_bytes(path.read_bytes()[:-8])
        with self.assertRaisesRegex(ValueError, "checksum"):
            data.validate(dest)
        self.assertTrue(path.exists())

    def test_archive_round_trip_preserves_sql_types_and_full_removed_rows(self):
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("ALTER TABLE calls ADD COLUMN binary_note BLOB")
            db.execute("ALTER TABLE calls ADD COLUMN real_note REAL")
            db.execute("UPDATE calls SET binary_note=?,real_note=? WHERE id='unneeded-old'", (b'\x00\xfffixture', 0.00001))
            db.commit()
        dest, receipt = self.build("lifecycle")
        descriptor = receipt["backup"]["datasets"]["core"]
        found = None
        with gzip.open(descriptor["archive_path"], "rt") as stream:
            for line in stream:
                row = json.loads(line)
                if row.get("record") == "row" and row["table"] == "calls":
                    values = dict(zip(row["columns"], map(archive.from_sql_value, row["values"])))
                    if values["id"] == "unneeded-old":
                        found = values
        self.assertEqual(found["binary_note"], b'\x00\xfffixture')
        self.assertEqual(found["real_note"], 0.00001)
        self.assertEqual(found["result"], '{}')
        self.assertEqual(Path(descriptor["archive_path"]).stat().st_mode & 0o077, 0)
        data.validate(dest)

    def test_reusable_worker_and_publication_ledgers_survive_cancelled_history(self):
        with closing(sqlite3.connect(self.core)) as db:
            db.executescript("""
                CREATE TABLE worker_pools(receiver TEXT,tool TEXT REFERENCES tools(id),PRIMARY KEY(receiver,tool));
                CREATE TABLE workers(id TEXT PRIMARY KEY,receiver TEXT,tool TEXT,token_sha256 TEXT,slots INTEGER,
                    FOREIGN KEY(receiver,tool) REFERENCES worker_pools(receiver,tool));
                CREATE TABLE worker_ready(worker TEXT REFERENCES workers(id),revision TEXT REFERENCES tool_revisions(id));
                CREATE TABLE worker_claims(worker TEXT REFERENCES workers(id),invocation TEXT REFERENCES calls(id),ended INTEGER);
                CREATE TABLE tool_revision_validations(invocation TEXT PRIMARY KEY REFERENCES calls(id),revision TEXT REFERENCES tool_revisions(id));
                CREATE TABLE compositions(id TEXT PRIMARY KEY REFERENCES calls(id));
                CREATE TABLE composition_members(composition TEXT REFERENCES compositions(id),revision TEXT REFERENCES tool_revisions(id));
                CREATE TABLE composition_bindings(receiver TEXT,composition TEXT REFERENCES compositions(id),activation TEXT REFERENCES calls(id));
                CREATE TABLE composition_validations(invocation TEXT PRIMARY KEY REFERENCES calls(id),composition TEXT REFERENCES compositions(id));
                INSERT INTO worker_pools VALUES('reusable','probe.echo.v1');
                INSERT INTO workers VALUES('original-worker','reusable','probe.echo.v1','original-credential-sha',2);
                INSERT INTO worker_ready VALUES('original-worker','selected-revision');
                INSERT INTO worker_claims VALUES('original-worker','unneeded-old',1);
                INSERT INTO calls VALUES('revision-check','probe.echo.v1','old','participant:owner','succeeded','{}','{"validated":true}');
                INSERT INTO tool_revision_validations VALUES('revision-check','selected-revision');
                INSERT INTO calls VALUES('selected-composition','probe.echo.v1','old','participant:owner','succeeded','{}','{}');
                INSERT INTO compositions VALUES('selected-composition');
                INSERT INTO composition_members VALUES('selected-composition','selected-revision');
                INSERT INTO composition_bindings VALUES('reusable','selected-composition','selected-composition');
                INSERT INTO calls VALUES('composition-check','probe.echo.v1','old','participant:owner','succeeded','{}','{"validated":true}');
                INSERT INTO composition_validations VALUES('composition-check','selected-composition');
            """)
        dest, _ = self.build("runtime")
        with closing(sqlite3.connect(dest/"coordination.sqlite")) as db:
            self.assertEqual(db.execute("SELECT token_sha256,slots FROM workers").fetchone(), ('original-credential-sha',2))
            self.assertEqual(list(db.execute("SELECT * FROM worker_ready")), [('original-worker','selected-revision')])
            self.assertEqual(db.execute("SELECT count(*) FROM worker_claims").fetchone()[0], 0)
            self.assertEqual(list(db.execute("SELECT * FROM composition_members")), [('selected-composition','selected-revision')])
            self.assertEqual(list(db.execute("SELECT * FROM tool_revision_validations")), [('revision-check','selected-revision')])
            self.assertEqual(list(db.execute("SELECT * FROM composition_validations")), [('composition-check','selected-composition')])
        data.validate(dest)

    def test_cancel_withdraws_old_uncertain_question_after_exact_backup(self):
        original = data.encode({"question": "old owner question "*4000, "delivery": "queued-resume-unconfirmed"})
        with closing(sqlite3.connect(self.flow)) as db:
            db.execute("ALTER TABLE originating_thread_outbox ADD COLUMN body TEXT")
            db.execute("CREATE TABLE owner_delivery_status(packet TEXT PRIMARY KEY,state TEXT,detail TEXT,invocation TEXT,generation INTEGER,next_poll REAL)")
            db.execute("INSERT INTO originating_thread_outbox VALUES('old-notice','old-case','flow-originating-thread',1,?)", (original,))
            db.execute("INSERT INTO owner_delivery_status VALUES('old-notice','uncertain',?,'old-notice-attempt',0,0)", (original,))
            db.commit()
        dest, receipt = self.build("lifecycle")
        with closing(sqlite3.connect(dest/"flow.sqlite")) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM originating_thread_outbox").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM owner_delivery_status").fetchone()[0], 0)
            packet, issue, job, state, backup = db.execute("SELECT packet,issue,job,state,backup FROM flow_retired_notices").fetchone()
            self.assertEqual((packet,issue,job,state), ('old-notice','old-case','old','expired-on-job-cancel'))
            self.assertEqual(json.loads(backup), receipt["backup"]["datasets"]["flow"])
        archived = []
        with gzip.open(receipt["backup"]["datasets"]["flow"]["archive_path"], "rt") as stream:
            for line in stream:
                row = json.loads(line)
                if row.get("record") == "row" and row["table"] == "owner_delivery_status":
                    archived.append(dict(zip(row["columns"], map(archive.from_sql_value,row["values"]))))
        self.assertEqual(archived[0]["state"], 'uncertain')
        self.assertEqual(archived[0]["detail"], original)
        data.validate(dest)

    def test_repeated_retirement_preserves_notice_guards_and_counts_only_new_packets(self):
        backups = self.root/"job-backups"
        with closing(sqlite3.connect(self.flow)) as db:
            db.execute("INSERT INTO originating_thread_outbox VALUES('old-notice','old-case','flow-originating-thread',1)")
            db.commit()
        first, first_receipt = self.build("lifecycle", backup_root=backups)
        self.assertEqual(first_receipt["preview"]["tables"]["flow"]["flow_retired_notices"],
                         {"keep":0,"remove":0,"add":1})
        data.validate(first)
        with closing(sqlite3.connect(first/"flow.sqlite")) as db:
            original_guard = db.execute("SELECT * FROM flow_retired_notices WHERE packet='old-notice'").fetchone()

        # Treat the first candidate as the next ordinary runtime. A second job
        # is canceled, and a legacy copy of the already guarded notice resurfaces.
        # The old guard must survive even while its issue-owned rows retire again.
        self.core, self.flow = first/"coordination.sqlite", first/"flow.sqlite"
        with closing(sqlite3.connect(self.core)) as db:
            db.execute("INSERT INTO jobs VALUES('second-old','owner')")
            db.execute("INSERT INTO calls VALUES('second-receipt','probe.echo.v1','second-old','participant:owner','succeeded','{}','{}')")
            db.execute("INSERT INTO cancelled_jobs VALUES('second-old','participant:owner')")
            db.commit()
        with closing(sqlite3.connect(self.flow)) as db:
            db.executemany("INSERT INTO issues VALUES(?,?,'cancelled')", [('old-case','old'),('second-case','second-old')])
            db.executemany("INSERT INTO originating_thread_outbox VALUES(?,?,'flow-originating-thread',1)",
                           [('old-notice','old-case'),('second-notice','second-case')])
            db.commit()
        preview = data.preview(self.core,self.flow,mode="lifecycle",backup_root=backups)
        self.assertEqual(preview["tables"]["flow"]["flow_retired_notices"], {"keep":1,"remove":0,"add":1})
        second = self.root/"second-candidate"
        second_receipt = data.build(self.core,self.flow,second,mode="lifecycle",backup_root=backups,
                                    expected_preview=preview["preview_sha256"])
        self.assertTrue(data.validate(second)["backup_verified"])
        with closing(sqlite3.connect(second/"flow.sqlite")) as db:
            self.assertEqual(db.execute("SELECT * FROM flow_retired_notices WHERE packet='old-notice'").fetchone(), original_guard)
            self.assertEqual(db.execute("SELECT count(*) FROM flow_retired_notices").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT state FROM flow_retired_notices WHERE packet='second-notice'").fetchone()[0],
                             'expired-on-job-cancel')
            self.assertEqual(db.execute("SELECT count(*) FROM originating_thread_outbox").fetchone()[0], 0)
            second_guards = list(db.execute("SELECT * FROM flow_retired_notices ORDER BY packet"))
        self.assertTrue(archive.verify_bundle(first_receipt["backup"])["verified"])
        self.assertTrue(archive.verify_bundle(second_receipt["backup"])["verified"])
        # Existing runtime guards stay in SQLite and are never included among
        # the second job's removed-history backup records.
        descriptor = second_receipt["backup"]["datasets"]["flow"]
        with gzip.open(descriptor["archive_path"],"rt") as stream:
            records = [json.loads(line) for line in stream]
        self.assertFalse(any(row.get("table") == 'flow_retired_notices' for row in records))
        self.assertEqual(sum(row.get("table") == 'originating_thread_outbox' for row in records), 2)

        # A further pass adds no guards and preserves both exact prior records.
        self.core, self.flow = second/"coordination.sqlite", second/"flow.sqlite"
        preview = data.preview(self.core,self.flow,mode="lifecycle",backup_root=backups)
        self.assertEqual(preview["tables"]["flow"]["flow_retired_notices"], {"keep":2,"remove":0,"add":0})
        third = self.root/"third-candidate"
        third_receipt = data.build(self.core,self.flow,third,mode="lifecycle",backup_root=backups,
                                   expected_preview=preview["preview_sha256"])
        data.validate(third)
        with closing(sqlite3.connect(third/"flow.sqlite")) as db:
            self.assertEqual(list(db.execute("SELECT * FROM flow_retired_notices ORDER BY packet")), second_guards)
            db.execute("DELETE FROM flow_retired_notices WHERE packet='second-notice'")
            db.commit()
        # Even with a recomputed file checksum, ordinary candidate row-count
        # validation rejects an omitted guard instead of exempting the table.
        third_receipt["candidates"]["flow"]["sha256"] = data.file_digest(third/"flow.sqlite")
        third_receipt.pop("candidate_sha256")
        third_receipt["candidate_sha256"] = data.digest(third_receipt)
        (third/"retirement.json").write_text(data.encode(third_receipt)+"\n")
        with self.assertRaisesRegex(ValueError,"flow:flow_retired_notices count differs"):
            data.validate(third)


if __name__ == "__main__":
    unittest.main()
