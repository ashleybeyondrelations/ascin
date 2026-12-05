"""Faults between Core/Flow replacement and authenticated health restore both files."""
from pathlib import Path
import json
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from host_journal import durable_json, maintenance_lock
from runtime_maintenance import recover, lock_sources, fence_admission


class Recovery(unittest.TestCase):
    def test_admission_cannot_race_the_idle_check_and_service_stop(self):
        with tempfile.TemporaryDirectory() as temp:
            core = Path(temp) / "coordination.sqlite"
            with sqlite3.connect(core) as db:
                db.execute("CREATE TABLE calls(id,state)")
                db.execute("INSERT INTO calls VALUES('prior','succeeded')")
            with fence_admission(core):
                with sqlite3.connect(core, timeout=0) as concurrent:
                    with self.assertRaises(sqlite3.OperationalError):
                        concurrent.execute("INSERT INTO calls VALUES('racing','running')")
            with sqlite3.connect(core) as db:
                db.execute("INSERT INTO calls VALUES('next','queued')")
            with self.assertRaisesRegex(ValueError, "unsettled"):
                with fence_admission(core):
                    self.fail("a queued call was discarded by maintenance")

    def test_unstopped_flow_writer_prevents_replacement(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            core, flow = root / "coordination.sqlite", root / "flow.sqlite"
            core.write_bytes(b"original core")
            flow.write_bytes(b"original flow")
            with maintenance_lock(Path(str(flow) + ".lock")):
                with self.assertRaises(BlockingIOError):
                    lock_sources(core, flow)
            core_locks, flow_locks = lock_sources(core, flow)
            core_locks.close()
            flow_locks.close()
            self.assertEqual(core.read_bytes(), b"original core")
            self.assertEqual(flow.read_bytes(), b"original flow")

    def test_partial_swap_restores_both_and_original_service_state(self):
        for swapped in (0, 1, 2):
            with self.subTest(swapped=swapped), tempfile.TemporaryDirectory() as temp:
                host = Path(temp)
                entries = []
                for index, name in enumerate(("core.sqlite", "flow.sqlite")):
                    path = host / name
                    with sqlite3.connect(path) as db:
                        db.execute("CREATE TABLE identity(value)")
                        db.execute("INSERT INTO identity VALUES('original')")
                    backup = Path(str(path) + ".retirement-backup")
                    if index < swapped:
                        path.rename(backup)
                        with sqlite3.connect(path) as db:
                            db.execute("CREATE TABLE identity(value)")
                            db.execute("INSERT INTO identity VALUES('compact')")
                    entries.append({"path": str(path), "backup": str(backup)})
                intent = {"phase": "installed", "files": entries,
                          "units": ["flow.service", "core.service"], "running": ["core.service"]}
                durable_json(host / "data-maintenance.json", intent)
                actions = []
                recover(host, lambda action, unit: actions.append((action, unit)))
                self.assertEqual(actions[-1], ("start", "core.service"))
                self.assertNotIn(("start", "flow.service"), actions)
                for entry in entries:
                    with sqlite3.connect(entry["path"]) as db:
                        self.assertEqual(db.execute("SELECT value FROM identity").fetchone()[0], "original")
                actions.clear()
                recover(host, lambda action, unit: actions.append((action, unit)))
                self.assertEqual(actions, [])

    def test_verified_cutover_releases_old_files_after_restart(self):
        with tempfile.TemporaryDirectory() as temp:
            host = Path(temp)
            target = host / "core.sqlite"
            target.write_bytes(b"compact")
            backup = host / "core.sqlite.retirement-backup"
            backup.write_bytes(b"old bulk history")
            durable_json(host / "data-maintenance.json", {"phase": "verified", "files": [
                {"path": str(target), "backup": str(backup)}], "units": ["core.service"], "running": ["core.service"]})
            recover(host, lambda *args: True)
            self.assertEqual(target.read_bytes(), b"compact")
            self.assertFalse(backup.exists())
            self.assertEqual(json.loads((host / "data-maintenance.json").read_text())["phase"], "complete")


if __name__ == "__main__":
    unittest.main()
