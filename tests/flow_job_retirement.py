"""Real owner backups and coordinated removal, including validation failure recovery."""
import hashlib
import json
from pathlib import Path
import runpy
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

PROJECT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(PROJECT / "src"), str(PROJECT / "flow")]
from host_journal import durable_json
import runtime_maintenance
from job_retirement import DatasetOwners


class FlowRetirement(unittest.TestCase):
    def exercise(self, fail_validation, automatic=False, migration_authority=False):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, host = root / "source", root / "host"
            source.mkdir()
            subprocess.run(["git", "init", "-qb", "main", source], check=True)
            (source / "README.md").write_text("fixture\n")
            subprocess.run(["git", "-C", source, "add", "."], check=True)
            subprocess.run(["git", "-C", source, "-c", "user.name=fixture", "-c", "user.email=fixture@localhost",
                            "commit", "-qm", "fixture"], check=True)
            fixtures = root / "fixtures"
            fixtures.mkdir()
            original_core, original_flow = runpy.run_path(str(PROJECT / "tests/runtime_data.py"))["fixture"](fixtures)
            state = host / "datasets/current"
            state.mkdir(parents=True)
            flow_folder = host / "flow"
            flow_folder.mkdir()
            core, flow = state / "coordination.sqlite", flow_folder / "flow.sqlite"
            original_core.rename(core)
            original_flow.rename(flow)
            logs, artifacts = state / "logs", state / "artifacts"
            logs.mkdir()
            artifacts.mkdir()
            log = logs / "call-unneeded-old.log"
            log.write_text("job diagnostic\n")
            content = b"job-owned artifact"
            digest = hashlib.sha256(content).hexdigest()
            artifact = artifacts / digest
            artifact.write_bytes(content)
            with sqlite3.connect(core) as db:
                db.execute("ALTER TABLE calls ADD COLUMN artifact_sha256 TEXT")
                db.execute("UPDATE calls SET artifact_sha256=? WHERE id='unneeded-old'", (digest,))
            native = host / "native-receiver/delivery.sqlite"
            native.parent.mkdir()
            with sqlite3.connect(native) as db:
                db.execute("CREATE TABLE deliveries(id TEXT PRIMARY KEY,attempt TEXT,outcome TEXT)")
                db.execute("INSERT INTO deliveries VALUES('unneeded-old','attempt','{}')")
            keys = host / "keys"
            keys.mkdir()
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", keys / "approval.pem"],
                           check=True, capture_output=True)
            subprocess.run(["openssl", "pkey", "-in", keys / "approval.pem", "-pubout", "-out", host / "approval.pub"],
                           check=True, capture_output=True)
            selected = {"dataset_id": "current", "generation": 1, "artifact_sha256": "a" * 64, "release_id": "fixture"}
            durable_json(host / "journal.json", {"hub_id": "fixture", "selected": selected, "pending": None, "transactions": {}})
            durable_json(host / "host.json", {"host_id": "fixture", "hub_id": "fixture", "repository": str(source),
                                             "unit": "core.service", "port": 1})
            policies = {}
            if migration_authority:
                for name in ("disposable-policy.json", "native-receiver/batch-policy.json",
                             "native-receiver/production-batches/batch-policy.json"):
                    path = host / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    durable_json(path, {"allow_reviewed_migrations": True, "allow_authored_migration": True})
                    policies[path] = path.read_bytes()
                with sqlite3.connect(core) as db:
                    db.execute("ALTER TABLE jobs ADD COLUMN job_type TEXT DEFAULT 'ascin.case.v1'")
                    db.execute("INSERT INTO jobs VALUES('flow-deployment','owner','ascin.monitor.v1')")
                    db.execute("INSERT INTO participants VALUES('flow-native-delivery','delivery-role','fixture-hash')")
                    db.execute("""CREATE TABLE grants(id TEXT PRIMARY KEY,job TEXT REFERENCES jobs(id),
                        recipient TEXT REFERENCES participants(id),tool TEXT REFERENCES tools(id),
                        single_use INTEGER NOT NULL,revoked_by TEXT)""")
                    for operation in ("inspect-migration", "rehearse-migration"):
                        tool = "maintenance." + operation + ".v1"
                        db.execute("INSERT INTO tools VALUES(?,?)", (tool, json.dumps({"id": tool})))
                        db.execute("INSERT INTO grants VALUES(?,'flow-deployment','flow-native-delivery',?,0,NULL)",
                                   ("standing-" + operation, tool))
                    standing_grants = db.execute("SELECT * FROM grants ORDER BY id").fetchall()
            backups = root / "outside-backups"
            owners = DatasetOwners(host, source, backups)
            running = {"core.service", "flow.service", "native.service"}
            def control(action, unit):
                if action == "is-active":
                    return unit in running
                if action == "stop":
                    running.discard(unit)
                if action == "start":
                    running.add(unit)
                return True
            def health(host, selection):
                phase = json.loads((host / "data-maintenance.json").read_text())["phase"]
                if fail_validation and phase == "installed":
                    raise ValueError("injected validation failure")
                self.assertEqual(selection, selected)
            if fail_validation:
                with self.assertRaisesRegex(ValueError, "injected"):
                    runtime_maintenance.maintain(host, source, ["flow.service", "native.service"], owners=owners,
                        backup_root=backups, control=control, check_health=health)
                with sqlite3.connect(core) as db:
                    self.assertIsNotNone(db.execute("SELECT 1 FROM calls WHERE id='unneeded-old'").fetchone())
                with sqlite3.connect(native) as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM deliveries").fetchone()[0], 1)
                self.assertTrue(log.exists() and artifact.exists())
            else:
                original_preview = runtime_maintenance.data.preview
                def fenced_preview(*args, **kwargs):
                    self.assertNotIn("core.service", running,
                        "idle Core housekeeping can invalidate a full preview before the writer fence")
                    return original_preview(*args, **kwargs)
                with patch.object(runtime_maintenance.data, "preview", side_effect=fenced_preview):
                    result = runtime_maintenance.maintain(host, source, ["flow.service", "native.service"], owners=owners,
                        backup_root=backups, control=control, check_health=health, automatic=automatic)
                self.assertEqual(result["state"], "complete")
                self.assertTrue(result["backup"]["verified"])
                with sqlite3.connect(core) as db:
                    self.assertIsNone(db.execute("SELECT 1 FROM calls WHERE id='unneeded-old'").fetchone())
                    self.assertIsNotNone(db.execute("SELECT 1 FROM calls WHERE id='active-proof'").fetchone())
                with sqlite3.connect(native) as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM deliveries").fetchone()[0], 0)
                    self.assertEqual(db.execute("SELECT count(*) FROM retired_deliveries").fetchone()[0], 1)
                self.assertFalse(log.exists() or artifact.exists())
                self.assertFalse(owners.pending())
            self.assertTrue(list(backups.rglob("*.json")))
            self.assertEqual(running, {"core.service", "flow.service", "native.service"})
            if migration_authority:
                for path, expected in policies.items():
                    self.assertEqual(path.read_bytes(), expected)
                with sqlite3.connect(core) as db:
                    self.assertEqual(db.execute("SELECT * FROM grants ORDER BY id").fetchall(), standing_grants)
                    self.assertEqual(db.execute("SELECT job_type FROM jobs WHERE id='flow-deployment'").fetchone(),
                                     ("ascin.monitor.v1",))
                compact = root / "runtime-candidate"
                preview = runtime_maintenance.data.preview(core, flow, mode="runtime", source=source,
                                                            backup_root=backups)
                runtime_maintenance.data.build(core, flow, compact, mode="runtime", source=source,
                                               backup_root=backups, expected_preview=preview["preview_sha256"])
                runtime_maintenance.data.validate(compact)
                with sqlite3.connect(compact / "coordination.sqlite") as db:
                    self.assertEqual(db.execute("SELECT * FROM grants ORDER BY id").fetchall(), standing_grants)
                for path, expected in policies.items():
                    self.assertEqual(path.read_bytes(), expected)

    def test_flow_coordinates_each_owner_after_verified_external_backup(self):
        self.exercise(False)

    def test_failed_validation_restores_databases_before_any_owner_removal(self):
        self.exercise(True)

    def test_automatic_cleanup_previews_only_after_idle_core_is_fenced(self):
        self.exercise(False, automatic=True)

    def test_job_retirement_preserves_standing_migration_authority_and_receiver_policies(self):
        self.exercise(False, migration_authority=True)


if __name__ == "__main__":
    unittest.main()
