"""Protocol regression: overflow hydration must preserve the deliberate scoped-denial check."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

PROVIDER = Path(__file__).with_name('flow_provider.py')

class DeployerDenial(unittest.TestCase):
    def test_minimal_scoper_bootstraps_with_pinned_views(self):
        with tempfile.TemporaryDirectory() as folder:
            work = Path(folder)/'session'
            work.mkdir()
            env = {**os.environ,'ASCIN_CODEX_HEADLESS_WORKERS':'1','ASCIN_TEST_CASE_RECORDS':'0'}
            env.pop('ASCIN_TEST_LEASED_CASE', None)
            with subprocess.Popen([sys.executable,'-u',str(PROVIDER.resolve())],cwd=work,env=env,
                    stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as child:
                def send(value):
                    child.stdin.write(json.dumps(value)+'\n')
                    child.stdin.flush()
                def read():
                    line = child.stdout.readline()
                    self.assertTrue(line, 'provider stopped before the pinned-context read')
                    return json.loads(line)
                def reply(call,result):
                    send({'id':call['id'],'result':{'contentItems':[{'text':json.dumps(
                        {'state':'succeeded','result':result})}]}})
                def view(ref,content):
                    call = read()
                    self.assertEqual(call['params']['tool'],'case_record_read_v1')
                    self.assertEqual(call['params']['arguments'],ref)
                    reply(call,{**ref,'content':content})
                prefix = 'reviewed/assignment-scoper/'
                catalog = {'section':prefix+'catalog','revision':1}
                task_ref = {'section':prefix+'task','revision':1}
                scope = {'section':prefix+'scope','revision':1}
                evidence = {'section':'reviewed/test-evidence','revision':2,'limit':8}
                try:
                    send({'id':1,'method':'thread/start','params':{'ephemeral':False,'model':'fixture',
                        'config':{'model_reasoning_effort':'medium'}}})
                    read()
                    inline = {'job':'work-scoper','task':'Scoper: Scope the requested change.',
                              'context':catalog}
                    send({'id':2,'method':'turn/start','params':{'input':[{'text':json.dumps(inline)}]}})
                    self.assertEqual(read()['result']['turn']['id'],'turn')
                    view(catalog,{'task':task_ref,'approved_scope':scope,'evidence':evidence})
                    view(task_ref,{'stage':'Scoper','instruction':'Scope the request.','inputs':{}})
                    view(scope,{'request':'Return a count of two.'})
                    lookup = read()
                    self.assertEqual(lookup['params']['tool'],'case_record_read_v1')
                    self.assertEqual(lookup['params']['arguments'],{**evidence,'purpose':'findings'})
                    reply(lookup,{'entries':[],'next':None,'revision':2})
                    report = read()
                    self.assertEqual(report['params']['tool'],'case_report_v1')
                    self.assertEqual(report['params']['arguments']['outcome'],'blocked')
                    self.assertEqual(report['params']['arguments']['evidence'],[])
                    reply(report,{})
                    self.assertEqual(read()['method'],'turn/completed')
                finally:
                    child.stdin.close()
                    child.wait(timeout=10)
                    diagnostic = child.stderr.read()
                self.assertEqual(child.returncode,0,diagnostic)

    def test_overflow_read_does_not_shift_expected_denial(self):
        with tempfile.TemporaryDirectory() as folder:
            work = Path(folder)/'session'
            work.mkdir()
            with subprocess.Popen([sys.executable,'-u',str(PROVIDER.resolve())],cwd=work,
                    env={**os.environ,'ASCIN_CODEX_HEADLESS_WORKERS':'1'},stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as child:
                def send(value):
                    child.stdin.write(json.dumps(value)+'\n')
                    child.stdin.flush()
                def read():
                    line = child.stdout.readline()
                    self.assertTrue(line, 'scripted provider stopped before the expected protocol response')
                    return json.loads(line)
                def reply(call,receipt):
                    send({'id':call['id'],'result':{'contentItems':[{'text':json.dumps(receipt)}]}})
                try:
                    send({'id':1,'method':'thread/start','params':{'ephemeral':False,'model':'fixture',
                        'config':{'model_reasoning_effort':'medium'}}})
                    read()
                    inline = {'stage':'Deployer','handoff_overflow':'deployer'}
                    send({'id':2,'method':'turn/start','params':{'input':[{'text':json.dumps(inline)}]}})
                    read()
                    hydration = read()
                    self.assertEqual(hydration['params']['arguments'],{'invocation':'deployer'})
                    full = {'stage':'Deployer','evidence':[], 'deployment_recovery':{'receipt':'failed-deployment'}}
                    reply(hydration,{'state':'succeeded','result':{'handoff_overflow':{'content':full}}})
                    denied = read()
                    self.assertEqual(denied['params']['arguments'],{'invocation':'manual-observe'})
                    self.assertGreater(denied['id'],100)
                    reply(denied,{'state':'failed','detail':'receipt outside job authority'})
                    recovery = read()
                    self.assertEqual(recovery['params']['tool'],'receipt_inspect_v1')
                    self.assertEqual(recovery['params']['arguments'],{'invocation':'failed-deployment'})
                finally:
                    child.stdin.close()
                    child.wait(timeout=10)
                    diagnostic = child.stderr.read()
                self.assertEqual(child.returncode,0,diagnostic)

if __name__ == '__main__':
    unittest.main(verbosity=2)
