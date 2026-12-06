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
    def test_disposable_and_batch_profiles_read_the_current_context_contract(self):
        for stage in ('Scoper','plan_checks'):
            with self.subTest(stage=stage),tempfile.TemporaryDirectory() as folder:
                root=Path(folder);work=root/'session';work.mkdir();inputs=root/'inputs';inputs.mkdir()
                env={k:v for k,v in os.environ.items() if not k.startswith('ASCIN_')}
                env.update(ASCIN_CODEX_HEADLESS_WORKERS='1',ASCIN_TEST_CASE_RECORDS='0')
                if stage=='Scoper':env['ASCIN_TEST_LEASED_CASE']=str(inputs)
                with subprocess.Popen([sys.executable,'-u',str(PROVIDER.resolve())],cwd=work,env=env,
                        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as child:
                    def send(value):
                        child.stdin.write(json.dumps(value)+'\n');child.stdin.flush()
                    def read():
                        line=child.stdout.readline()
                        self.assertTrue(line,'scripted worker could not consume the admitted data contract')
                        return json.loads(line)
                    def reply(call,result):
                        send({'id':call['id'],'result':{'contentItems':[{'text':json.dumps(
                            {'id':'call-'+str(call['id']),'state':'succeeded','result':result})}]}})
                    def pointer(name):return {'section':'reviewed/assignment-profile/'+name,'revision':1}
                    def view(name,content):
                        call=read();self.assertEqual(call['params']['tool'],'case_record_read_v1')
                        self.assertEqual(call['params']['arguments'],pointer(name))
                        reply(call,{**pointer(name),'content':content})
                    try:
                        send({'id':1,'method':'thread/start','params':{'ephemeral':False,'model':'fixture',
                            'config':{'model_reasoning_effort':'medium'}}});read()
                        label='Scoper' if stage=='Scoper' else 'Batch plan_checks'
                        inline={'job':'work-profile','task':label+': Read the admitted views.','context':pointer('catalog')}
                        send({'id':2,'method':'turn/start','params':{'input':[{'text':json.dumps(inline)}]}})
                        self.assertEqual(read()['result']['turn']['id'],'turn')
                        if stage=='Scoper':
                            view('catalog',{'task':pointer('task'),'approved_scope':pointer('scope'),
                                            'evidence':{'section':'reviewed/test-evidence','revision':2}})
                            view('task',{'stage':stage,'inputs':{}})
                            view('scope',{'request':'Prove a disposable lifecycle change.'})
                            source=read();self.assertEqual(source['params']['tool'],'source_read_v1')
                            reply(source,{'path':'flow/fresh_disposable.py','content':'# pinned source'})
                        else:
                            view('catalog',{'task':pointer('task'),'batch_evidence':pointer('batch-evidence')})
                            view('task',{'stage':stage,'inputs':{'prior':pointer('prior')}})
                            view('prior',{'id':'composed'})
                            view('batch-evidence',{'compose':pointer('compose'),'members':pointer('unneeded-members')})
                            view('compose','composed')
                            inspected=read();self.assertEqual(inspected['params']['tool'],'receipt_inspect_v1')
                            self.assertEqual(inspected['params']['arguments'],{'invocation':'composed'})
                            reply(inspected,{'id':'composed'})
                            artifact=read();self.assertEqual(artifact['params']['tool'],'artifact_put_v1')
                            content=artifact['params']['arguments']['content']
                            self.assertTrue(json.loads(content)['steps'])
                            reply(artifact,{'invocation':'recipe','sha256':artifact['params']['arguments']['sha256'],
                                            'size':len(content.encode())})
                        report=read();self.assertEqual(report['params']['tool'],'case_report_v1')
                        self.assertEqual(report['params']['arguments']['outcome'],'passed')
                        reply(report,{})
                        self.assertEqual(read()['method'],'turn/completed')
                    finally:
                        child.stdin.close();child.wait(timeout=10);diagnostic=child.stderr.read()
                    self.assertEqual(child.returncode,0,diagnostic)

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
