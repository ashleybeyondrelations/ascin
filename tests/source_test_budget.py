"""Real namespace/rlimit coverage for B16; no mocked runner or fixture assertions."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

PROJECT = Path(__file__).resolve().parents[1]
RUNNER = (PROJECT / 'src/case_worker.py').read_text()
MIB = 1 << 20


class SourceTestBudget(unittest.TestCase):
    def run_test(self, code, budget, source=None):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tree = root / 'tree'
            tree.mkdir()
            (tree / '.git').mkdir()
            script = root / 'regression.py'
            script.write_text(code)
            return subprocess.run(['/usr/bin/python3', '-IB', '-c', RUNNER,
                                   str(source or tree), str(script), str(budget)],
                                  capture_output=True, text=True, timeout=40)

    def test_sqlite_fixture_requires_authorized_budget(self):
        # Same saved test and assertions on both runs; SQLite's 1 MiB boundary
        # previously prevented fixture setup before any migration assertion.
        regression = '''import sqlite3
with sqlite3.connect('/tmp/fixture.sqlite') as db:
    db.execute('create table fixture (value blob)')
    db.execute('insert into fixture values (?)', (b'x' * (2 << 20),))
    assert db.execute('select length(value) from fixture').fetchone()[0] == 2 << 20
    db.execute('alter table fixture add column migrated integer default 1')
    assert db.execute('select migrated from fixture').fetchone()[0] == 1
'''
        low = self.run_test(regression, MIB)
        self.assertNotEqual(low.returncode, 0, low.stdout)
        self.assertIn('per-file budget exhausted', low.stderr)
        self.assertIn('source_test_file_bytes=1048576', low.stderr)
        self.assertNotIn('"passed": false', low.stdout)
        enough = self.run_test(regression, 4 * MIB)
        self.assertEqual(enough.returncode, 0, enough.stderr)
        evidence = json.loads(enough.stdout)
        self.assertTrue(evidence['passed'])
        self.assertEqual(evidence['source_test_file_bytes'], 4 * MIB)

    def test_b13_exact_migration_fixture_preserves_all_assertions(self):
        regression = "import runpy; runpy.run_path('/source/tests/case_record_migration.py', run_name='__main__')"
        constrained = self.run_test(regression, MIB, source=PROJECT)
        self.assertNotEqual(constrained.returncode, 0)
        self.assertIn('source_test_file_bytes=1048576', constrained.stderr)
        result = self.run_test(regression, 16 * MIB, source=PROJECT)
        self.assertEqual(result.returncode, 0, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertTrue(evidence['passed'], evidence['output'])
        self.assertIn('Ran 5 tests', evidence['output'])

    def test_output_is_separate_and_other_limits_remain(self):
        result = self.run_test('''import os, resource
assert resource.getrlimit(resource.RLIMIT_FSIZE) == (1048576, 1048576)
assert resource.getrlimit(resource.RLIMIT_AS) == (512 << 20,) * 2
assert resource.getrlimit(resource.RLIMIT_CPU) == (20, 21)
assert resource.getrlimit(resource.RLIMIT_CORE) == (0, 0)
try:
    resource.setrlimit(resource.RLIMIT_FSIZE, (2 << 20,) * 2)
except (ValueError, OSError):
    pass
else:
    raise AssertionError('regression raised its own hard ceiling')
try:
    open('/source/escape', 'w')
except OSError:
    pass
else:
    raise AssertionError('source writable')
assert os.statvfs('/tmp').f_blocks * os.statvfs('/tmp').f_frsize == 32 << 20
print('x' * (2 << 20))
''', MIB)
        self.assertEqual(result.returncode, 0, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertTrue(evidence['passed'])
        self.assertEqual(len(evidence['output']), 8192)

    def test_scratch_exhaustion_is_not_a_behavioral_baseline(self):
        result = self.run_test("""for index in range(3):
    with open('/tmp/fixture-' + str(index), 'wb') as fixture:
        fixture.write(b'x' * (12 << 20))
""", 16 * MIB)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('scratch budget exhausted (33554432 bytes)', result.stderr)
        self.assertNotIn('"passed": false', result.stdout)

    def test_assertions_still_fail_and_invalid_budget_is_rejected(self):
        result = self.run_test("assert False, 'behavioral regression'", 4 * MIB)
        self.assertEqual(result.returncode, 0, result.stderr)
        evidence = json.loads(result.stdout)
        self.assertFalse(evidence['passed'])
        self.assertIn('behavioral regression', evidence['output'])
        # A legal fixture exactly at the ceiling is not proof of exhaustion.
        result = self.run_test("with open('/tmp/exact', 'wb') as fixture: fixture.write(b'x' * (1 << 20))\nassert False, 'real assertion at exact ceiling'", MIB)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(json.loads(result.stdout)['passed'])
        for budget in (0, 16 * MIB + 1):
            result = self.run_test('pass', budget)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('source_test_file_bytes', result.stderr)


if __name__ == '__main__':
    unittest.main()
