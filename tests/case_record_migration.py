"""Exact schema44→49 seed migration and durable case-record continuity."""
from copy import deepcopy
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import unittest
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from migration_snapshot import backup_database, snapshot_inventory, verify_continuity


def compact(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False)


class CaseRecordMigration(unittest.TestCase):
    def fixture(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = root / 'historical.sqlite'
        db = sqlite3.connect(path)
        self.addCleanup(db.close)
        tools = json.loads((ROOT / 'tools.json').read_text())
        for tool in tools:
            if tool['id'] == 'source.read.v1':
                tool['input_schema'] = {'additionalProperties': False,
                    'properties': {'path': {'type': 'string'}}, 'required': [], 'type': 'object'}
        db.executescript('CREATE TABLE tools(id TEXT PRIMARY KEY,definition TEXT NOT NULL);'
                        'CREATE TABLE workspace(path TEXT NOT NULL);'
                        'CREATE TABLE calls(id TEXT PRIMARY KEY,tool TEXT NOT NULL,state TEXT NOT NULL,'
                        'detail TEXT,artifact_sha256 TEXT);')
        db.execute('INSERT INTO workspace VALUES(?)', (str(root),))
        db.executemany('INSERT INTO tools VALUES(?,?)', [(t['id'], compact(t)) for t in tools])
        db.commit()
        scripts = {}
        for script in (ROOT / 'src').glob('*.sql'):
            match = re.search(r'PRAGMA user_version=(\d+)', script.read_text())
            if match:
                scripts[int(match[1])] = script.read_text()
        for version in range(1, 45):
            db.executescript(scripts[version])
        db.execute("INSERT INTO calls(id,tool,state,input,result,artifact_sha256) VALUES"
                   "('saved-read','source.read.v1','succeeded','{\"path\":\"old.txt\"}',"
                   "'{\"content\":\"historical\"}',?)", ('a' * 64,))
        db.execute("INSERT INTO calls(id,tool,state,input) VALUES"
                   "('queued-read','source.read.v1','queued','{\"path\":\"pending.txt\"}')")
        db.commit()
        return path, db, scripts

    def test_real_inventory_classifies_new_tables_and_exact_input_upgrade(self):
        path, db, scripts = self.fixture()
        before = snapshot_inventory(path)
        for version in (45, 46, 47, 48):
            db.executescript(scripts[version])
            after = snapshot_inventory(path)
            verify_continuity(before, after)
        db.executescript(scripts[49])
        audited = snapshot_inventory(path)
        verify_continuity(after, audited)
        self.assertEqual(audited['schema_version'], 49)
        self.assertEqual(audited['records']['mediator_log_events'], [])
        self.assertEqual(before['records']['calls'], audited['records']['calls'])
        self.assertEqual(after['records'], audited['records'])
        after = audited
        self.assertEqual(before['records']['calls'], after['records']['calls'])
        self.assertEqual(before['artifact_sha256s'], after['artifact_sha256s'])
        migrated = json.loads(db.execute("SELECT definition FROM tools WHERE id='source.read.v1'").fetchone()[0])
        seed = next(t for t in json.loads((ROOT / 'tools.json').read_text()) if t['id'] == 'source.read.v1')
        self.assertEqual(migrated, seed)
        for category in ('logical_cases', 'case_record_revisions', 'batch_case_occurrences', 'batch_member_manifests'):
            self.assertEqual(after['records'][category], [])
        restart = snapshot_inventory(path)
        verify_continuity(after, restart)
        self.assertEqual(after, restart)
        # Only the input schema transition is allowed; descriptions and other schemas remain exact.
        for mutate in ('description', 'args', 'protocol', 'schema'):
            damaged = deepcopy(after)
            row = next(t for t in damaged['records']['tools'] if t['id'] == 'source.read.v1')
            definition = json.loads(row['definition'])
            if mutate == 'schema':
                definition['input_schema']['properties']['offset'] = {'type': 'string'}
            else:
                definition[mutate] = ['extra'] if mutate == 'args' else 'altered'
            row['definition'] = compact(definition)
            with self.assertRaisesRegex(ValueError, 'changed historical record in tools'):
                verify_continuity(before, damaged)
        # No special allowance outside the version46 boundary.
        same_version = deepcopy(before)
        same_version['records']['tools'] = after['records']['tools']
        with self.assertRaises(ValueError):
            verify_continuity(before, same_version)

    def test_populated_case_records_and_batch_bindings_survive_backup_and_loss_is_rejected(self):
        path, db, scripts = self.fixture()
        for version in (45, 46, 47, 48):
            db.executescript(scripts[version])
        db.execute("INSERT INTO logical_cases VALUES('saved-read','{\"brief\":\"retained\"}','{\"source\":\"pin\"}')")
        db.execute("INSERT INTO case_record_revisions VALUES('saved-read','reviewed/handoff-work',1,"
                   "'{\"text\":\"Exact scope\\nlines\\n\"}','core:handoff','work','pin','saved-read')")
        db.execute("INSERT INTO batch_case_occurrences VALUES('work','saved-read')")
        db.execute("INSERT INTO batch_member_manifests VALUES('batch',7,'saved-read',"
                   "'{\"revision\":1,\"sha256\":\"frozen\",\"entries\":[]}')")
        db.commit()
        before = snapshot_inventory(path)
        copy = path.with_name('backup.sqlite')
        backup_database(path, copy)
        self.assertEqual(before, snapshot_inventory(copy))
        verify_continuity(before, snapshot_inventory(copy))
        for category in ('logical_cases', 'case_record_revisions', 'batch_case_occurrences', 'batch_member_manifests'):
            with self.subTest(category=category):
                damaged = deepcopy(before)
                damaged['records'][category] = []
                with self.assertRaisesRegex(ValueError, 'missing historical record in ' + category):
                    verify_continuity(before, damaged)
                damaged = deepcopy(before)
                row = damaged['records'][category][0]
                field = next(k for k in row if k in ('initial_request', 'content', 'case_id', 'manifest'))
                row[field] = 'altered'
                with self.assertRaises(ValueError):
                    verify_continuity(before, damaged)

    def test_reordered_historical_schema_remains_unchanged(self):
        path, db, scripts = self.fixture()
        row = db.execute("SELECT definition FROM tools WHERE id='source.read.v1'").fetchone()[0]
        definition = json.loads(row)
        schema = definition['input_schema']
        definition['input_schema'] = {key: schema[key] for key in reversed(schema)}
        db.execute("UPDATE tools SET definition=? WHERE id='source.read.v1'", (compact(definition),))
        db.commit()
        before = snapshot_inventory(path)
        for version in (45, 46, 47, 48):
            db.executescript(scripts[version])
        after = snapshot_inventory(path)
        verify_continuity(before, after)
        self.assertEqual(db.execute("SELECT definition FROM tools WHERE id='source.read.v1'").fetchone()[0], compact(definition))
        changed = deepcopy(after)
        target = next(t for t in changed['records']['tools'] if t['id'] == 'source.read.v1')
        target['definition'] = compact(next(t for t in json.loads((ROOT / 'tools.json').read_text()) if t['id'] == 'source.read.v1'))
        with self.assertRaises(ValueError):
            verify_continuity(before, changed)

    def test_launcher_build_packages_schema48_inventory_helper(self):
        from launcher_bundle import build, verified_files
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        archive = root / 'ascin-launcher.zip'
        build(ROOT / 'src', archive)
        with ZipFile(archive) as package:
            files = {name: package.read(name) for name in package.namelist()}
        manifest = verified_files(files)
        self.assertEqual(manifest['coordinator_schemas'], list(range(5, 50)))
        self.assertEqual(files['migration_snapshot.py'], (ROOT / 'src/migration_snapshot.py').read_bytes())
        self.assertEqual(files['release_check.py'],
                         (ROOT / 'utilities/ascin_rehearsal/release_check.py').read_bytes())

    def test_custom_registration_is_not_normalized_into_seed(self):
        path, db, scripts = self.fixture()
        db.execute("UPDATE tools SET definition=json_set(definition,'$.input_schema.required',json('[\"path\"]')) WHERE id='source.read.v1'")
        db.commit()
        before = snapshot_inventory(path)
        for version in (45, 46, 47, 48):
            db.executescript(scripts[version])
        after = snapshot_inventory(path)
        verify_continuity(before, after)
        prior = next(t for t in before['records']['tools'] if t['id'] == 'source.read.v1')
        self.assertEqual(prior, next(t for t in after['records']['tools'] if t['id'] == prior['id']))
        damaged = deepcopy(after)
        row = next(t for t in damaged['records']['tools'] if t['id'] == 'source.read.v1')
        row['definition'] = compact(next(t for t in json.loads((ROOT / 'tools.json').read_text()) if t['id'] == 'source.read.v1'))
        with self.assertRaises(ValueError):
            verify_continuity(before, damaged)


if __name__ == '__main__':
    unittest.main(verbosity=2)
