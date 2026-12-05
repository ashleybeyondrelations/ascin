"""Focused storage retirement guards; all mutations are temporary fixtures."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import sqlite3
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from storage_cleanup import cleanup, policy, bounded_rollback, discover_resources, discover_host_datasets, job_file_candidates
from file_retirement import export_files, verify_files


class StorageCleanup(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.protected = {"version": 1, "consumers": []}

    def candidate(self, path, **extra):
        return {"path": str(path), "kind": "build-cache", "consumer": "case:finished",
                "released": True, "release_event": "individual-test-accepted", "reproducible": True, **extra}

    def apply(self, candidates, **kwargs):
        return cleanup(candidates, self.protected, roots=[self.root], preview=False,
                       fenced=True, recheck=lambda _: True, **kwargs)

    def backup(self, path, job="finished"):
        core = self.root / "backup-core.sqlite"
        with sqlite3.connect(core) as db:
            db.execute("CREATE TABLE IF NOT EXISTS cancelled_jobs(job TEXT PRIMARY KEY)")
            db.execute("INSERT OR IGNORE INTO cancelled_jobs VALUES(?)", [job])
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        return export_files(core, job, [path], Path(temporary.name) / "backup", fenced=True)

    def test_live_consumer_and_recheck_prevent_removal(self):
        scratch = self.root / "build"
        scratch.mkdir()
        (scratch / "file").write_bytes(b"work")
        candidate = self.candidate(scratch)
        self.protected["consumers"] = [{"consumer": "batch:waiting", "reason": "combined-test-input",
                                        "release_event": "batch-tested", "paths": [str(scratch)]}]
        self.assertEqual(len(self.apply([candidate])["holds"]), 1)
        self.assertTrue(scratch.exists())
        self.protected["consumers"] = []
        result = cleanup([candidate], self.protected, roots=[self.root], preview=False,
                         fenced=True, recheck=lambda _: False)
        self.assertEqual(result["files"], 0)
        self.assertTrue(scratch.exists())
        result = self.apply([candidate])
        self.assertEqual(result["files"], 1)
        self.assertFalse(scratch.exists())
        self.assertEqual(self.apply([candidate])["resources"][0]["outcome"], "already-absent")

    def test_digest_sharing_and_budget(self):
        data = b"immutable"
        digest = hashlib.sha256(data).hexdigest()
        artifact = self.root / digest
        artifact.write_bytes(data)
        keep = self.root / "consumer-copy"
        os.link(artifact, keep)
        candidate = self.candidate(artifact, kind="artifact", sha256=digest, job="finished", explicit_cancel=True)
        backup = self.backup(artifact)
        preview = cleanup([candidate], self.protected, {"reclaim_max_bytes": 3}, roots=[self.root], backups=[backup])
        self.assertEqual(preview["files"], 0)
        self.assertTrue(artifact.exists())
        result = self.apply([candidate], backups=[backup])
        self.assertEqual(result["estimated_returned_bytes"], 0)
        self.assertEqual(keep.read_bytes(), data)
        self.assertFalse(artifact.exists())

    def test_symlinks_overlap_and_wrong_artifact_are_refused(self):
        folder = self.root / "folder"
        folder.mkdir()
        (folder / "unsafe").symlink_to("/tmp")
        with self.assertRaises(ValueError):
            self.apply([self.candidate(folder)])
        (folder / "unsafe").unlink()
        child = folder / "child"
        child.write_bytes(b"data")
        with self.assertRaises(ValueError):
            cleanup([self.candidate(folder), self.candidate(child)], self.protected, roots=[self.root])
        with self.assertRaises(ValueError):
            self.apply([self.candidate(child, kind="artifact", sha256="a" * 64, job="finished", explicit_cancel=True)], backups=[self.backup(child)])
        with self.assertRaises(ValueError):
            cleanup([self.candidate(folder)], self.protected, roots=[self.root], preview=False)

    def test_diagnostic_caps_and_settings_compatibility(self):
        self.assertEqual(policy({})["rollback_count"], 1)
        self.assertFalse(policy({"storage": {"cleanup_enabled": False}})["cleanup_enabled"])
        for invalid in [{"rollback_count": 2}, {"reclaim_max_files": 0}, {"admission_bytes": 0}, {"unexpected": True}]:
            with self.assertRaises(ValueError):
                policy(invalid)
        log = self.root / "last.log"
        log.write_bytes(b"trace")
        candidate = self.candidate(log, kind="diagnostic", job="finished", explicit_cancel=True)
        backup = self.backup(log)
        retained = self.apply([candidate], backups=[backup], settings={"diagnostic_seconds": 3600, "diagnostic_bytes": 5})
        self.assertEqual(retained["files"], 0)
        self.assertTrue(log.exists())
        removed = self.apply([candidate], backups=[backup], settings={"diagnostic_seconds": 3600, "diagnostic_bytes": 4})
        self.assertEqual(removed["files"], 1)

    def test_current_pending_and_one_rollback(self):
        journal = {"selected": {"generation": 4}, "pending": "next", "transactions": {
            "old": {"previous": {"generation": 1}},
            "recent": {"previous": {"generation": 3}},
            "next": {"previous": {"generation": 4}, "target": {"generation": 5}}}}
        self.assertEqual({value["generation"] for value in bounded_rollback(journal)}, {3, 4, 5})
        self.assertEqual({value["generation"] for value in bounded_rollback(journal, {"rollback_count": 0})}, {4, 5})

    def test_large_owned_tree_advances_in_bounded_chunks(self):
        scratch = self.root / "large-build"
        scratch.mkdir()
        for number in range(9):
            (scratch / str(number)).write_bytes(b"build")
        candidate = self.candidate(scratch)
        counts = []
        for _ in range(3):
            result = self.apply([candidate], settings={"reclaim_max_files": 3, "reclaim_max_bytes": 15})
            counts.append(result["files"])
        self.assertEqual(counts, [3, 3, 3])
        self.assertFalse(scratch.exists())

    def test_discovery_respects_core_and_case_artifact_references(self):
        core = sqlite3.connect(":memory:")
        self.addCleanup(core.close)
        core.executescript("CREATE TABLE calls(id,job,state,artifact_sha256); CREATE TABLE case_record_revisions(content);")
        artifacts = self.root / "artifacts"
        artifacts.mkdir()
        digests = []
        for text in (b"Core", b"case", b"orphan"):
            digest = hashlib.sha256(text).hexdigest()
            (artifacts / digest).write_bytes(text)
            digests.append(digest)
        core.execute("INSERT INTO calls VALUES('done','job','succeeded',?)", [digests[0]])
        core.execute("INSERT INTO case_record_revisions VALUES(?)", ['{"artifact":{"sha256":"' + digests[1] + '"}}'])
        owned = self.root / "build/call-done"
        owned.mkdir(parents=True)
        (owned / "cache").write_bytes(b"cache")
        analysis = {"jobs": [{"job": "job", "cache_cleanup": True, "explicit_cancel": True, "retire": True, "holds": [], "checkpoint": "case-canceled"}]}
        found = discover_resources(core, self.root, analysis)
        self.assertEqual({row["path"] for row in found["candidates"]}, {str(owned)})
        backup = self.backup(artifacts / digests[2], job="job")
        found = discover_resources(core, self.root, analysis, backups=[backup])
        self.assertEqual({row["path"] for row in found["candidates"]}, {str(owned), str(artifacts / digests[2])})
        core.execute("INSERT INTO calls VALUES('producer','active','running',NULL)")
        found = discover_resources(core, self.root, analysis)
        self.assertEqual({row["path"] for row in found["candidates"]}, {str(owned)})

    def test_maintenance_function_uses_owned_resource_discovery(self):
        from runtime_maintenance import release_resources
        core = self.root / "coordination.sqlite"
        with sqlite3.connect(core) as db:
            db.executescript("CREATE TABLE jobs(id); CREATE TABLE calls(id,job,state,tool,artifact_sha256); "
                             "CREATE TABLE cancelled_jobs(job); INSERT INTO jobs VALUES('job'); "
                             "INSERT INTO calls VALUES('done','job','succeeded','compile',NULL); "
                             "INSERT INTO cancelled_jobs VALUES('job');")
        owned = self.root / "build/call-done"
        owned.mkdir(parents=True)
        (owned / "cache").write_bytes(b"cache")
        preview = release_resources(core, None, self.root, {}, preview=True)
        self.assertEqual(preview["files"], 1)
        self.assertTrue(owned.exists())
        actual = release_resources(core, None, self.root, {})
        self.assertEqual(actual["files"], 1)
        self.assertFalse(owned.exists())

    def host_datasets(self):
        selections = {name: {"dataset_id": name, "generation": number}
                      for number, name in ((1, "old"), (3, "rollback"), (4, "current"), (5, "pending"))}
        for name in (*selections, "unknown"):
            path = self.root / "datasets" / name
            path.mkdir(parents=True)
            (path / "dataset.json").write_text(json.dumps({"hub_id": "hub", "dataset_id": name}))
            (path / "coordination.sqlite").write_bytes(b"old-database")
            (path / "source-notes.txt").write_text("preserve source-owned metadata")
            (path / "build").mkdir()
            (path / "build/cache").write_bytes(b"reproducible")
        journal = {"hub_id": "hub", "selected": selections["current"], "pending": "next", "transactions": {
            "old": {"phase": "confirmed", "previous": None, "target": selections["old"]},
            "recent": {"phase": "confirmed", "confirmed_unix": 1000,
                       "previous": selections["rollback"], "target": selections["current"]},
            "next": {"phase": "prepared", "previous": selections["current"], "target": selections["pending"]}}}
        return journal

    def test_host_dataset_current_pending_and_rollback_window(self):
        journal = self.host_datasets()
        fresh = discover_host_datasets(self.root, journal, {"rollback_seconds": 10}, now=1001)
        self.assertEqual({row["consumer"] for row in fresh["candidates"]}, {"dataset:old"})
        expired = discover_host_datasets(self.root, journal, {"rollback_seconds": 10}, now=1011)
        self.assertEqual({row["consumer"] for row in expired["candidates"]}, {"dataset:old", "dataset:rollback"})
        self.assertTrue((self.root / "datasets/unknown/coordination.sqlite").exists())

    def test_host_dataset_open_fd_and_lock_are_consumer_holds(self):
        from host_journal import maintenance_lock
        journal = self.host_datasets()
        old = self.root / "datasets/old"
        with (old / "coordination.sqlite").open("rb"):
            held = discover_host_datasets(self.root, journal, now=1001)
            self.assertFalse(held["candidates"])
            self.assertIn("process", held["holds"][0]["reason"])
        with maintenance_lock(old / "hub.lock"):
            held = discover_host_datasets(self.root, journal, now=1001)
            self.assertFalse(held["candidates"])
            self.assertIn("lock", held["holds"][0]["reason"])

    def test_host_dataset_payload_retirement_preserves_identity_and_source(self):
        journal = self.host_datasets()
        found = discover_host_datasets(self.root, journal, now=1001)
        result = cleanup(found["candidates"], self.protected, roots=found["roots"], preview=False,
                         fenced=True, recheck=lambda _: True)
        self.assertEqual(result["files"], 1)
        old = self.root / "datasets/old"
        self.assertTrue((old / "coordination.sqlite").exists())
        self.assertFalse((old / "build").exists())
        self.assertTrue((old / "dataset.json").exists())
        self.assertTrue((old / "source-notes.txt").exists())

    def test_host_dataset_unit_and_declared_consumers_hold_payloads(self):
        journal = self.host_datasets()
        old = self.root / "datasets/old"
        protected = {"version": 1, "consumers": [{"consumer": "manual-reader", "reason": "needed input",
            "release_event": "reader completes", "paths": [str(old / "coordination.sqlite")]}]}
        held = discover_host_datasets(self.root, journal, now=1001, protected=protected)
        self.assertFalse(held["candidates"])
        self.assertIn("declared consumer", held["holds"][0]["reason"])
        units = self.root / ".config/systemd/user"
        units.mkdir(parents=True)
        (units / "old.service").write_text("[Service]\nWorkingDirectory=" + str(old) + "\n")
        with patch("storage_cleanup.Path.home", return_value=self.root):
            held = discover_host_datasets(self.root, journal, now=1001)
        self.assertFalse(held["candidates"])
        self.assertIn("unit", held["holds"][0]["reason"])

    def test_managed_maintenance_rechecks_old_datasets_and_keeps_byte_cap(self):
        from runtime_maintenance import release_resources
        journal = self.host_datasets()
        journal["transactions"]["recent"]["confirmed_unix"] = time.time()
        (self.root / "journal.json").write_text(json.dumps(journal))
        core = self.root / "datasets/current/coordination.sqlite"
        core.unlink()
        with sqlite3.connect(core) as db:
            db.executescript("CREATE TABLE jobs(id); CREATE TABLE calls(id,job,state,tool,artifact_sha256);")
        old = self.root / "datasets/old"
        (old / "artifacts").mkdir()
        (old / "artifacts/payload").write_bytes(b"artifact")
        held = release_resources(core, None, core.parent, {"reclaim_max_bytes": 4}, preview=True)
        self.assertEqual(held["files"], 0)
        self.assertTrue(any("byte budget" in row["reason"] for row in held["holds"]))
        actual = release_resources(core, None, core.parent, {"reclaim_max_bytes": 64})
        self.assertEqual(actual["files"], 1)
        self.assertTrue((old / "coordination.sqlite").exists())
        self.assertFalse((old / "build").exists())
        self.assertTrue((old / "artifacts").exists())
        self.assertTrue((old / "dataset.json").exists())
        self.assertTrue((self.root / "datasets/rollback/coordination.sqlite").exists())

    def test_job_data_requires_cancellation_and_round_trip_file_backup(self):
        log = self.root / "result.log"
        log.write_bytes(b"job result")
        candidate = self.candidate(log, kind="diagnostic", job="finished")
        self.assertIn("explicit cancellation", self.apply([candidate])["holds"][0]["reason"])
        candidate["explicit_cancel"] = True
        self.assertIn("verified external", self.apply([candidate])["holds"][0]["reason"])
        backup = self.backup(log)
        verify_files(backup, job="finished", path=log)
        log.write_bytes(b"changed result")
        self.assertEqual(self.apply([candidate], backups=[backup])["files"], 0)
        log.write_bytes(b"job result")
        self.assertEqual(self.apply([candidate], backups=[backup])["files"], 1)
        self.assertTrue(Path(backup["archive_path"]).exists())

    def test_inventory_holds_operational_registry_and_covers_owned_logs_artifacts(self):
        core = sqlite3.connect(":memory:")
        self.addCleanup(core.close)
        core.executescript("CREATE TABLE cancelled_jobs(job); CREATE TABLE calls(id,job,artifact_sha256); INSERT INTO cancelled_jobs VALUES('gone');")
        digest = hashlib.sha256(b"artifact").hexdigest()
        (self.root / "logs").mkdir()
        (self.root / "artifacts").mkdir()
        (self.root / "logs/call-owned.log").write_text("result")
        (self.root / "artifacts" / digest).write_bytes(b"artifact")
        (self.root / "runtime-settings.json").write_text("private operational configuration")
        core.execute("INSERT INTO calls VALUES('owned','gone',?)", [digest])
        found = job_file_candidates(core, ["gone"], self.root)
        self.assertEqual(set(found["gone"]), {str(self.root / "logs/call-owned.log"), str(self.root / "artifacts" / digest)})
        with self.assertRaises(ValueError):
            job_file_candidates(core, ["accepted"], self.root)

    def test_reusable_instance_baseline_is_not_an_orphan_after_job_backup(self):
        core = sqlite3.connect(":memory:")
        self.addCleanup(core.close)
        core.executescript("CREATE TABLE calls(id,job,state,artifact_sha256); CREATE TABLE instances(fields);")
        digest = hashlib.sha256(b"runtime-baseline").hexdigest()
        (self.root / "artifacts").mkdir()
        artifact = self.root / "artifacts" / digest
        artifact.write_bytes(b"runtime-baseline")
        backup = self.backup(artifact, job="gone")
        analysis = {"jobs": [{"job": "gone", "explicit_cancel": True, "retire": True, "cache_cleanup": False, "holds": []}]}
        self.assertEqual(len(discover_resources(core, self.root, analysis, backups=[backup])["candidates"]), 1)
        core.execute("INSERT INTO instances VALUES(?)", [json.dumps({"record": {"manifest": {"artifact_sha256": digest}}})])
        self.assertFalse(discover_resources(core, self.root, analysis, backups=[backup])["candidates"])

    def test_automatic_cache_cleanup_never_removes_nested_job_archives(self):
        cache = self.root / "disposable-source"
        archive = cache / ".ascin/job-backups/export"
        archive.mkdir(parents=True)
        (archive / "core.manifest.json").write_text(json.dumps({"retention": "preserve; never automatically delete", "state": "incomplete"}))
        (archive / "core.jsonl.gz").write_bytes(b"private incomplete archive")
        result = self.apply([self.candidate(cache)])
        self.assertEqual(result["files"], 0)
        self.assertIn("durable job backups", result["holds"][0]["reason"])
        self.assertTrue((archive / "core.jsonl.gz").exists())

    def test_file_backup_preserves_configured_free_space_floor_and_bounds_retries(self):
        import shutil
        core = self.root / "reserve-core.sqlite"
        with sqlite3.connect(core) as db:
            db.executescript("CREATE TABLE cancelled_jobs(job); INSERT INTO cancelled_jobs VALUES('gone');")
        source = self.root / "job.log"
        source.write_bytes(b"original job bytes")
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        destination = Path(temporary.name) / "backup"
        floor = 2 * 1024**3
        usage = shutil.disk_usage(self.root)
        low = usage._replace(free=floor + 512 * 1024)
        ample = usage._replace(free=floor + 8 * 1024**2)
        with patch("file_retirement.shutil.disk_usage", return_value=low):
            with self.assertRaisesRegex(ValueError, "configured reserve"):
                export_files(core, "gone", [source], destination, fenced=True, reserve_bytes=floor)
        self.assertFalse(destination.exists())
        # Another user consumes capacity after preflight. Streaming stops above
        # the same floor, retaining incomplete evidence and original job bytes.
        with patch("file_retirement.shutil.disk_usage", side_effect=[ample, ample, low]):
            with self.assertRaisesRegex(ValueError, "insufficient free space"):
                export_files(core, "gone", [source], destination, fenced=True, reserve_bytes=floor)
        retained = {path.name: path.read_bytes() for path in destination.iterdir()}
        self.assertTrue(retained)
        with patch("file_retirement.shutil.disk_usage", return_value=ample):
            with self.assertRaisesRegex(ValueError, "already exists"):
                export_files(core, "gone", [source], destination, fenced=True, reserve_bytes=floor)
        self.assertEqual(retained, {path.name: path.read_bytes() for path in destination.iterdir()})
        self.assertEqual(source.read_bytes(), b"original job bytes")

    def test_file_backup_passes_reserve_to_streaming_export(self):
        import retirement_archive
        import shutil
        core = self.root / "reserve-core.sqlite"
        with sqlite3.connect(core) as db:
            db.executescript("CREATE TABLE cancelled_jobs(job); INSERT INTO cancelled_jobs VALUES('gone');")
        source = self.root / "job.log"
        source.write_bytes(b"retained bytes")
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        floor = 2 * 1024**3
        usage = shutil.disk_usage(self.root)._replace(free=floor + 8 * 1024**2)
        with patch("file_retirement.shutil.disk_usage", return_value=usage), patch(
                "file_retirement.export_dataset", wraps=retirement_archive.export_dataset) as exported:
            descriptor = export_files(core, "gone", [source], Path(temporary.name) / "backup", fenced=True, reserve_bytes=floor)
        self.assertEqual(exported.call_args.kwargs["reserve_bytes"], floor)
        verify_files(descriptor, job="gone", path=source)


class OwnerDatasets(unittest.TestCase):
    def setUp(self):
        from job_data_adapters import operate
        self.operate = operate
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.backup_temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.backup_temp.cleanup)
        self.backups = Path(self.backup_temp.name)
        self.core = self.root / "core.sqlite"
        with sqlite3.connect(self.core) as db:
            db.executescript("CREATE TABLE cancelled_jobs(job TEXT,actor TEXT); CREATE TABLE calls(id,job,state,tool); "
                "INSERT INTO cancelled_jobs VALUES('gone','owner'); "
                "INSERT INTO calls VALUES('case','gone','succeeded','flow.start.v1'), "
                "('native-old','gone','succeeded','maintenance.observe.v1'), "
                "('accepted-call','accepted','succeeded','maintenance.observe.v1');")

    def native(self):
        dataset = self.root / "native.sqlite"
        with sqlite3.connect(dataset) as db:
            db.executescript("CREATE TABLE deliveries(id TEXT PRIMARY KEY,attempt TEXT,outcome TEXT); "
                "CREATE TABLE case_deliveries(id TEXT PRIMARY KEY,issue TEXT); "
                "INSERT INTO case_deliveries VALUES('native-old','case');")
            db.executemany("INSERT INTO deliveries VALUES(?,?,?)", [
                ('native-old', 'attempt-old', json.dumps({'result': 'original'})),
                ('accepted-call', 'accepted-attempt', json.dumps({'result': 'keep'}))])
        return dataset

    def test_native_owner_exact_backup_post_core_gc_removal_and_replay(self):
        dataset = self.native()
        with self.assertRaises(ValueError):
            self.operate('native-receiver', 'export', dataset, self.core, ['accepted'], directory=self.backups / 'bad', fenced=True)
        receipt = self.operate('native-receiver', 'export', dataset, self.core, ['gone'], directory=self.backups / 'native', fenced=True)
        with sqlite3.connect(dataset) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM deliveries').fetchone()[0], 2)
        # The owning operation carries verified original cancellation proof and
        # can finish after Core has committed its compact cancellation dataset.
        with sqlite3.connect(self.core) as db:
            db.execute('DELETE FROM cancelled_jobs')
            db.execute('DELETE FROM calls')
        result = self.operate('native-receiver', 'remove', dataset, self.core, ['gone'], descriptor=receipt, fenced=True)
        self.assertEqual(result['removed_records'], 2)
        self.assertEqual(self.operate('native-receiver', 'remove', dataset, self.core, ['gone'], descriptor=receipt, fenced=True)['removed_records'], 0)
        with sqlite3.connect(dataset) as db:
            self.assertEqual(db.execute('SELECT id FROM deliveries').fetchall(), [('accepted-call',)])
            self.assertEqual(db.execute('SELECT id,attempt FROM retired_deliveries').fetchall(), [('native-old', 'attempt-old')])
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
        from native_receiver import cycle
        class Receiver:
            def call(self, method, path, payload=None):
                if method == 'POST':
                    return {'id': 'native-old', 'attempt': 'attempt-old'}
                self.outcome = payload['outcome']
        class Target:
            def run(self, *args):
                raise AssertionError('retired native delivery replayed an external operation')
        receiver = Receiver()
        with sqlite3.connect(dataset) as db:
            self.assertEqual(cycle(db, receiver, Target()), 'native-old')
        self.assertTrue(receiver.outcome['retired'])

    def test_owner_corrupt_backup_and_pending_effect_preserve_rows(self):
        dataset = self.native()
        receipt = self.operate('native-receiver', 'export', dataset, self.core, ['gone'], directory=self.backups / 'native', fenced=True)
        with Path(receipt['archive_path']).open('ab') as file:
            file.write(b'corrupt')
        with self.assertRaises(ValueError):
            self.operate('native-receiver', 'remove', dataset, self.core, ['gone'], descriptor=receipt, fenced=True)
        with sqlite3.connect(dataset) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM deliveries').fetchone()[0], 2)
            db.execute("INSERT INTO case_deliveries VALUES('unresolved','case')")
        with self.assertRaises(ValueError):
            self.operate('native-receiver', 'export', dataset, self.core, ['gone'], directory=self.backups / 'pending', fenced=True)

    def test_relay_owner_archives_pending_question_and_installs_expired_guard(self):
        dataset = self.root / 'relay.sqlite'
        content = json.dumps([{'job': 'gone', 'issue': 'case'}, 'message'])
        with sqlite3.connect(dataset) as db:
            db.executescript('CREATE TABLE follow_ups(notice TEXT PRIMARY KEY,content TEXT,item TEXT); '
                'CREATE TABLE owner_deliveries(notice TEXT PRIMARY KEY,content TEXT,message TEXT,phase TEXT,queue_id TEXT,item TEXT,processing TEXT,diagnostic TEXT);')
            db.execute('INSERT INTO owner_deliveries VALUES(?,?,?,?,?,?,?,?)', ['notice', content, 'message', 'uncertain', None, None, None, ''])
        pending = self.operate('thread-relay', 'export', dataset, self.core, ['gone'], directory=self.backups / 'pending', fenced=True)
        import gzip
        self.assertIn(b'uncertain', gzip.decompress(Path(pending['archive_path']).read_bytes()))
        with sqlite3.connect(dataset) as db:
            self.assertEqual(db.execute('SELECT phase FROM owner_deliveries').fetchone()[0], 'uncertain')
            db.execute("UPDATE owner_deliveries SET phase='confirmed',item='item'")
            db.execute('INSERT INTO follow_ups VALUES(?,?,NULL)', ['notice', content])
        receipt = self.operate('thread-relay', 'export', dataset, self.core, ['gone'], directory=self.backups / 'relay', fenced=True)
        self.assertEqual(self.operate('thread-relay', 'remove', dataset, self.core, ['gone'], descriptor=receipt, fenced=True)['removed_records'], 2)
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
        from thread_relay import ThreadRelay, RetiredNotice
        with sqlite3.connect(dataset) as db:
            relay = ThreadRelay(None, None, None, None, db, '')
            with self.assertRaises(RetiredNotice):
                relay.owner_post('notice', content, 'message')

    def test_provisioning_uses_core_owner_and_unknown_owner_tables_stop_cleanup(self):
        from job_data_adapters import contracts
        contract = contracts()['owners']['provisioning']
        self.assertEqual(contract['provider'], 'core_retirement.CoreRetirementAdapter')
        self.assertIn('agent_roles', contract['keep_between_jobs'])
        self.assertNotIn('assignments', contract['keep_between_jobs'])
        dataset = self.native()
        with sqlite3.connect(dataset) as db:
            db.execute('CREATE TABLE future_unclassified(value)')
        with self.assertRaises(ValueError):
            self.operate('native-receiver', 'export', dataset, self.core, ['gone'], directory=self.backups / 'unknown', fenced=True)

    def test_callback_inbox_owner_keeps_other_case_and_fences_old_notice(self):
        dataset = self.root / 'inbox.sqlite'
        with sqlite3.connect(dataset) as db:
            db.executescript('CREATE TABLE notices(id TEXT PRIMARY KEY,issue TEXT,destination TEXT,reference TEXT,kind TEXT,payload TEXT);')
            db.executemany('INSERT INTO notices VALUES(?,?,?,?,?,?)', [
                ('old-notice', 'case', 'owner-thread', 'report', 'acceptance', '{}'),
                ('kept-notice', 'other-case', 'owner-thread', 'report2', 'acceptance', '{}')])
        descriptor = self.operate('callback-inbox', 'export', dataset, self.core, ['gone'], directory=self.backups / 'inbox', fenced=True)
        self.assertEqual(self.operate('callback-inbox', 'remove', dataset, self.core, ['gone'], descriptor=descriptor, fenced=True)['removed_records'], 1)
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
        from callback_inbox import Inbox, RetiredCallback
        with sqlite3.connect(dataset) as db:
            self.assertEqual(db.execute('SELECT id FROM notices').fetchall(), [('kept-notice',)])
            inbox = Inbox(db, {})
            with self.assertRaises(RetiredCallback):
                inbox.store('anything', 'anything', {'notice': 'old-notice'})

    def test_core_claim_withdrawal_skips_owner_post_and_callback_store(self):
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
        from thread_relay import ThreadRelay
        from callback_inbox import Inbox
        class Receiver:
            def call(self, method, path, payload=None):
                if method == 'POST':
                    return {'id': 'notice-call', 'attempt': 'attempt', 'retirement_origin_cancelled': True}
                self.outcome = payload['outcome']
        relay_receiver = Receiver()
        relay = ThreadRelay(object(), None, None, None, None, '')
        relay.receive(relay_receiver)
        self.assertTrue(relay_receiver.outcome['retired'])
        self.assertTrue(relay_receiver.outcome['withdrawn'])
        self.assertNotIn('delivery', relay_receiver.outcome)
        with sqlite3.connect(':memory:') as db:
            callback_receiver = Receiver()
            Inbox(db, {}).receive(callback_receiver)
            self.assertTrue(callback_receiver.outcome['withdrawn'])
            self.assertEqual(db.execute('SELECT count(*) FROM notices').fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
