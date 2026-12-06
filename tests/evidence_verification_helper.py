"""Shared public receipt verifier, H05 bindings and generated-program availability."""
from copy import deepcopy
import json
import importlib.util
import shutil
import subprocess
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
from acceptance_program import run
from evidence_verification import verify_context_read
from native_batch import write_once


def fixture(case, assignment, section, revision):
    expected = dict(invocation='read-' + assignment, assignment=assignment, job='job-' + case,
                    case=case, section=section, revision=revision, occurrence=assignment,
                    receipt=assignment, writer='core:assignment-context', source_pin='{"source":"abc123"}')
    receipt = dict(id=expected['invocation'], tool='case.record.read.v1', state='succeeded',
                   caller='assignment:' + assignment,
                   job=dict(id=expected['job'], source_commits={'source':'abc123'}),
                   result={key:expected[key] for key in ('case','section','revision','occurrence','receipt','writer','source_pin')})
    receipt['result'].update(content={'context':case}, sha256='a' * 64)
    return receipt, expected


class EvidenceVerification(unittest.TestCase):
    def test_distinct_contexts_share_contract_verification(self):
        for args in [('h05', 'reviewer', 'reviewed/assignment-reviewer/catalog', 1),
                     ('other-case', 'tester', 'reviewed/distinct-plan', 7)]:
            receipt, expected = fixture(*args)
            before = deepcopy((receipt, expected))
            self.assertEqual(verify_context_read(receipt, expected), expected)
            self.assertEqual((receipt, expected), before)

    def test_missing_failed_unlinked_stale_and_forged_receipts_are_rejected(self):
        original, expected = fixture('h05', 'reviewer', 'reviewed/assignment-reviewer/catalog', 1)
        mutations = [('tool','artifact.read.v1','tool'), ('state','failed','state'),
                     ('id','unlinked','invocation'), ('caller','assignment:other','caller')]
        for field, value, diagnostic in mutations:
            receipt = deepcopy(original)
            receipt[field] = value
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, diagnostic):
                verify_context_read(receipt, expected)
        for field in ('case', 'section', 'revision', 'occurrence', 'receipt', 'writer', 'source_pin'):
            receipt = deepcopy(original)
            receipt['result'][field] = 2 if field == 'revision' else 'forged'
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'result.' + field):
                verify_context_read(receipt, expected)
        for missing in (None, {}, {'tool':'case.record.read.v1'}):
            with self.assertRaises(ValueError):
                verify_context_read(missing, expected)
        receipt = deepcopy(original)
        del receipt['result']['sha256']
        with self.assertRaisesRegex(ValueError, 'sha256'):
            verify_context_read(receipt, expected)

    def test_packaged_runner_exposes_verified_packaged_helper(self):
        from runtime_install import package, verify
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repository = root / 'repository'
            (repository / 'flow').mkdir(parents=True)
            (repository / 'examples').mkdir()
            shutil.copytree(project / 'utilities', repository / 'utilities', ignore=shutil.ignore_patterns('__pycache__'))
            for path in (project / 'flow').iterdir():
                if path.is_file() and path.suffix in ('.py', '.json'):
                    shutil.copy2(path, repository / 'flow' / path.name)
            for name in ('maintenance-profiles.json', 'maintenance-role-briefs.json'):
                shutil.copy2(project / 'examples' / name, repository / 'examples' / name)
            def git(*args):
                return subprocess.check_output(['git', '-C', repository, *args], text=True).strip()
            git('init', '-q')
            git('add', '.')
            git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@localhost',
                '-c', 'commit.gpgsign=false', 'commit', '-qm', 'Package fixture')
            component = package(repository, git('rev-parse', 'HEAD'), root / 'versions')
            directory = root / 'versions' / component['sha256']
            manifest = verify(directory, component['sha256'])
            self.assertIn('evidence_verification.py', manifest['files'])
            self.assertEqual((directory / 'evidence_verification.py').read_bytes(),
                             (project / 'flow/evidence_verification.py').read_bytes())
            spec = importlib.util.spec_from_file_location('packaged_acceptance_program', directory / 'acceptance_program.py')
            packaged = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(packaged)
            receipt, expected = fixture('packaged-case', 'worker', 'reviewed/package-record', 3)
            source = """import json, sys
from evidence_verification import verify_context_read
initial = json.loads(sys.stdin.readline())
print(json.dumps({'id':'read', 'operation':'fixture'}), flush=True)
verify_context_read(json.loads(sys.stdin.readline()), initial['binding']['expected'])
print(json.dumps({'assertions':[{'id':'verified-package', 'passed':True, 'evidence':['read']}]}), flush=True)
"""
            results = packaged.run(source, {'expected':expected}, ['verified-package'],
                                   execute=lambda *_:receipt, retain=write_once, directory=root / 'ledger')
            self.assertTrue(results[0]['passed'])

    def test_generated_program_imports_only_approved_helper(self):
        fixtures = [fixture('h05', 'reviewer', 'reviewed/catalog', 1),
                    fixture('separate-case', 'different-assignment', 'reviewed/separate-record', 4)]
        source = '''import json, sys
from evidence_verification import verify_context_read
from pathlib import Path
assert not Path('/source').exists()
try:
    import acceptance_program
except ModuleNotFoundError:
    pass
else:
    raise AssertionError('broader Flow source was exposed')
initial = json.loads(sys.stdin.readline())
for index, expected in enumerate(initial['binding']['expected']):
    print(json.dumps({'id':'read-' + str(index), 'operation':'fixture'}), flush=True)
    observed = json.loads(sys.stdin.readline())
    verify_context_read(observed, expected)
print(json.dumps({'assertions':[{'id':'both-contexts', 'passed':True,
                                 'evidence':['read-0','read-1']}]}), flush=True)
'''
        with tempfile.TemporaryDirectory() as temporary:
            results = run(source, {'expected':[expected for _, expected in fixtures]}, ['both-contexts'],
                          execute=lambda invocation, request:fixtures[int(request['id'][-1])][0],
                          retain=write_once, directory=Path(temporary))
        self.assertTrue(results[0]['passed'])
        self.assertEqual(len(results[0]['receipts']), 2)


if __name__ == '__main__':
    unittest.main()
