"""Qualify owned packaging, registered inspection and the real Podman rehearsal action."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from git_pin import PROJECT, HUB, fixture_repository, hub
sys.path.insert(0, str(PROJECT / 'flow'))
import utility_runtime
utility_runtime.root()
from ascin_rehearsal import operations
from runtime_install import package, verify, changed, encode, digest


def settle(api, ident, payload, seconds=120):
    receipt = api('/invocations/' + ident, payload)
    deadline = time.monotonic() + seconds
    while receipt['state'] in ('queued', 'running'):
        if time.monotonic() > deadline:
            raise TimeoutError(ident)
        time.sleep(1.1)
        receipt = api('/invocations/' + ident)
    if receipt['state'] != 'succeeded':
        raise AssertionError(receipt)
    return receipt


class ProjectUtilities(unittest.TestCase):
    def test_package_carries_owned_implementations_and_detects_their_changes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            repo = fixture_repository(root / 'source')
            shutil.copytree(PROJECT / 'flow', repo / 'flow', ignore=shutil.ignore_patterns('__pycache__'))
            shutil.copytree(PROJECT / 'utilities', repo / 'utilities', ignore=shutil.ignore_patterns('__pycache__'))
            shutil.copytree(PROJECT / 'examples', repo / 'examples', ignore=shutil.ignore_patterns('__pycache__'))
            def commit():
                subprocess.run(['git', '-C', repo, 'add', '.'], check=True)
                subprocess.run(['git', '-C', repo, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@localhost',
                                'commit', '-qm', 'runtime fixture'], check=True)
                return subprocess.check_output(['git', '-C', repo, 'rev-parse', 'HEAD'], text=True).strip()
            before = commit()
            component = package(repo, before, root / 'versions')
            directory = root / 'versions' / component['sha256']
            manifest = verify(directory, component['sha256'])
            self.assertIn('ascin_rehearsal/rehearsal_setup.py', manifest['files'])
            self.assertEqual(manifest['version'], 2)
            subprocess.run([sys.executable, '-IB', '-c',
                            'import sys;sys.path.insert(0,sys.argv[1]);import rehearsal_setup,nested_fixture;'
                            'assert rehearsal_setup.__name__=="ascin_rehearsal.rehearsal_setup";'
                            'assert str(nested_fixture.HERE)==sys.argv[1]', str(directory)], check=True)
            (repo / 'utilities/ascin_rehearsal/driver.py').write_text('# updated utility\n')
            self.assertTrue(changed(repo, before, commit()))
            # Previously signed flat manifests retain their exact identity.
            legacy = root / 'legacy'
            legacy.mkdir()
            (legacy / 'ascin_flow.py').write_text('# legacy\n')
            old = {'version':1, 'source':before, 'files':{'ascin_flow.py':digest(b'# legacy\n')}}
            (legacy / 'component.json').write_bytes(encode(old))
            verify(legacy, digest(encode(old)))
            (directory / 'ascin_rehearsal/driver.py').write_text('# tampered\n')
            with self.assertRaises(ValueError):
                verify(directory, component['sha256'])

    def test_batch_bridge_retains_one_pending_registered_invocation(self):
        class Core:
            def __init__(self):
                self.requests = []
                self.ready = False
            def call(self, method, path, body):
                self.requests.append((path, body))
                if path.startswith('/jobs/'):
                    return {}
                if path.endswith('-code'):
                    return {'state':'succeeded', 'result':{'invocation':'code','sha256':'a'*64,'size':10}}
                return {'id':path.rsplit('/', 1)[1], 'state':'succeeded' if self.ready else 'running',
                        'result':{'passed':True, 'artifact_sha256':'b'*64}}
        core = Core()
        binding = {'target':{'artifact_sha256':'b'*64}, 'batch':'batch-one', 'issue':'member'}
        request = {'id':'run', 'operation':'rehearsal', 'program':'print("real scenario")', 'arguments':{}}
        with patch.object(operations.time, 'sleep'):
            with self.assertRaises(operations.RehearsalPending):
                operations.rehearse(core, 'build', binding, 'same-operation', request, job='case-job')
            core.ready = True
            result = operations.rehearse(core, 'build', binding, 'same-operation', request, job='case-job')
        self.assertTrue(result['passed'])
        self.assertEqual(core.requests[:2], core.requests[2:])
        binding['target']['artifact_sha256'] = 'c'*64
        with patch.object(operations.time, 'sleep'), self.assertRaisesRegex(ValueError, 'executable differs'):
            operations.rehearse(core, 'build', binding, 'other-operation', request, job='case-job')

    def test_registered_status_read_and_real_podman_scenario(self):
        profile_path = os.environ.get('ASCIN_PROJECT_UTILITY_TEST_PROFILE')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            repo = fixture_repository(root / 'source')
            (repo / 'README.md').write_text('isolated rehearsal source\n')
            subprocess.run(['git','-C',repo,'add','.'], check=True)
            subprocess.run(['git','-C',repo,'-c','user.name=Fixture','-c','user.email=fixture@localhost',
                            'commit','-qm','case source'], check=True)
            with hub(repo, root / 'state') as api:
                api('/jobs/utility-job', {'receiver':'ascin.coordination', 'job_type':'ascin.development.v1'})
                script = '''import json,os,pathlib,subprocess,sys,tempfile,urllib.request,time
source,binary=sys.argv[1:3]
time.sleep(5)
assert not any(key.startswith('ASCIN_') and key.endswith('TOKEN') for key in os.environ)
with tempfile.TemporaryDirectory() as folder:
    processes=[]; identities=[]
    try:
        for number in range(2):
            env=dict(os.environ,ASCIN_TOKEN=('test-'+str(number))*12,ASCIN_PORT='0')
            proc=subprocess.Popen([binary,source,folder+'/core-'+str(number)],env=env,stdout=subprocess.PIPE,text=True)
            processes.append(proc)
            url=proc.stdout.readline().strip()
            req=urllib.request.Request(url+'/hub',headers={'Authorization':'Bearer '+env['ASCIN_TOKEN']})
            with urllib.request.urlopen(req) as response: identities.append(json.load(response)['hub'])
            time.sleep(1.1)
        assert len(set(identities))==2
        print('x'*20000)
        print(json.dumps({'independent_cores':True,'count':len(identities)}))
    finally:
        for proc in processes: proc.terminate();proc.wait(timeout=10)
'''
                sha = hashlib.sha256(script.encode()).hexdigest()
                program = settle(api, 'program', {'job':'utility-job', 'tool':'artifact.put.v1',
                    'input':{'content':script,'sha256':sha}})['result']
                status = settle(api, 'status', {'job':'utility-job', 'tool':'case.runtime.read.v1', 'input':{'case':'program'}})
                self.assertEqual(status['result']['case'], 'program')
                # The fixture supplies a retained compiler output. This tests execution
                # and source/executable binding, independently of compilation/release acceptance.
                binary = HUB.read_bytes()
                artifact = hashlib.sha256(binary).hexdigest()
                (root / 'state/artifacts' / artifact).write_bytes(binary)
                (root / 'state/artifacts' / artifact).chmod(0o755)
                api('/jobs/build-job', {'receiver':'ascin.coordination', 'job_type':'ascin.build-release.v1'})
                pin = subprocess.check_output(['git','-C',repo,'rev-parse','HEAD'],text=True).strip()
                with closing(sqlite3.connect(root / 'state/coordination.sqlite')) as db, db:
                    db.execute("INSERT INTO calls(id,job,tool,state,input,artifact_sha256) VALUES('retained-build','build-job','coordination.build.v1','succeeded','{}',?)", [artifact])
                payload = {'job':'utility-job','tool':'case.rehearse.v1','input':{'program':program,'build':'retained-build'}}
                if profile_path:
                    # Core inherits only this enrolled runtime policy from the fixture environment.
                    api('/invocations/rehearsal', payload)
                    probe = settle(api, 'during-rehearsal', {'job':'utility-job',
                        'tool':'case.runtime.read.v1', 'input':{'case':'program'}}, 5)
                    self.assertEqual(probe['result']['case'], 'program')
                    self.assertIn(api('/invocations/rehearsal')['state'], ('queued', 'running'))
                    result = settle(api, 'rehearsal', payload, 180)
                    self.assertTrue(result['result']['passed'], result['result'])
                    self.assertIn('"independent_cores": true', result['result']['output'])
                    self.assertTrue(result['result']['output_truncated'])
                    self.assertEqual(result, api('/invocations/rehearsal', payload))
                else:
                    print('Podman execution requires ASCIN_PROJECT_UTILITY_TEST_PROFILE; API and packaging checks ran.')


if __name__ == '__main__':
    # The profile is operator input to the test controller, never a test argument.
    if os.environ.get('ASCIN_PROJECT_UTILITY_TEST_PROFILE'):
        os.environ['ASCIN_RELEASE_VM_CONFIG'] = os.environ['ASCIN_PROJECT_UTILITY_TEST_PROFILE']
    unittest.main(argv=[sys.argv[0]])
