"""Focused storage retirement guards; all mutations are temporary fixtures."""
import hashlib
import os
from pathlib import Path
import sys
import tempfile
import unittest
import sqlite3

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from storage_cleanup import cleanup, policy, bounded_rollback, discover_resources


class StorageCleanup(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.protected = {"version": 1, "consumers": []}

    def candidate(self, path, **extra):
        return {"path": str(path), "kind": "build-cache", "consumer": "case:finished",
                "released": True, "release_event": "individual-test-accepted", **extra}

    def apply(self, candidates, **kwargs):
        return cleanup(candidates, self.protected, roots=[self.root], preview=False,
                       fenced=True, recheck=lambda _: True, **kwargs)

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
        candidate = self.candidate(artifact, kind="artifact", sha256=digest)
        preview = cleanup([candidate], self.protected, {"reclaim_max_bytes": 3}, roots=[self.root])
        self.assertEqual(preview["files"], 0)
        self.assertTrue(artifact.exists())
        result = self.apply([candidate])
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
            self.apply([self.candidate(child, kind="artifact", sha256="a" * 64)])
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
        candidate = self.candidate(log, kind="diagnostic")
        retained = self.apply([candidate], settings={"diagnostic_seconds": 3600, "diagnostic_bytes": 5})
        self.assertEqual(retained["files"], 0)
        self.assertTrue(log.exists())
        removed = self.apply([candidate], settings={"diagnostic_seconds": 3600, "diagnostic_bytes": 4})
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
        analysis = {"jobs": [{"job": "job", "resource_cleanup": True, "holds": [], "checkpoint": "case-canceled"}]}
        found = discover_resources(core, self.root, analysis)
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


if __name__ == "__main__":
    unittest.main()
