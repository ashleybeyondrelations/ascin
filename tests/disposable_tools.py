"""A tool authored during a job collects its own observations through the guest API."""
import copy
import hashlib
import json
import secrets
from pathlib import Path
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from utility_enrollment_integration import utility_fixture
from ascin_flow import Client, digest
import acceptance_program
import disposable_tools
from native_batch import BatchTargets, write_once
from vm_slot_guest import dispatch

PROGRAM = '''import json,sys
start=json.loads(sys.stdin.readline())
b=start['binding']
log_limits=start['capabilities']['log_read']
print(json.dumps({'id':'guest-log','operation':'log','root':'project','name':'novel-check-observations','offset':0,'limit':log_limits['output_bytes']}),flush=True)
log=json.loads(sys.stdin.readline())
assert log['limits']==log_limits
assert 'member-log' in log['text'] and 'other-member' not in log['text']
def call(id,identity,method,path,body=None):
 r={'id':id,'operation':'request','identity':identity,'method':method,'path':path}
 if body is not None:r['body']=body
 print(json.dumps(r),flush=True)
 return json.loads(sys.stdin.readline())
print(json.dumps({'id':'reader','operation':'identity','name':'reader','receiver':'ascin.coordination','role':'tester.v1'}),flush=True)
reader=json.loads(sys.stdin.readline())
name='generated-'+b['call'][-24:]
assert call('open','operator','PUT','/jobs/'+name,{'receiver':'ascin.coordination','job_type':'ascin.development.v1'})['status']==200
value={'issue':b['issue'],'build':b['target']['release'],'value':b['arguments']['left'],'padding':'x'*12000}
assert call('write','operator','PUT','/jobs/'+name+'/messages/observed',{'topic':'test.observation','body':value})['status']==200
read=call('read','operator','GET','/jobs/'+name+'/messages')
assert read['status']==200 and read['body'][0]['body']==value,read
assert call('denied','reader','GET','/jobs/'+name+'/messages')['status']==403
assert call('read-after-denial','operator','GET','/jobs/'+name+'/messages')['body']==read['body']
print(json.dumps({'fields':{'matches':read['body'][0]['body']['value']==b['arguments']['right']}}),flush=True)
'''
REQUIREMENTS = [
    {'operation':'log','root':'project','name':'novel-check-observations'},
    {'operation':'identity','name':'reader','receiver':'ascin.coordination','role':'tester.v1'},
    {'operation':'request','identity':'operator','method':'PUT','route':'/jobs/{id}'},
    {'operation':'request','identity':'operator','method':'PUT','route':'/jobs/{id}/messages/{id}'},
    {'operation':'request','identity':'operator','method':'GET','route':'/jobs/{id}/messages'},
    {'operation':'request','identity':'reader','method':'GET','route':'/jobs/{id}/messages'},
]


def exercise(root):
    manifest=json.loads((Path(__file__).resolve().parents[1]/'utilities/utility.match-observation.v1/definition.json').read_text())
    manifest['disposable']={'entry':'utilities/utility.match-observation.v1/program.py','requirements':REQUIREMENTS}
    with utility_fixture(root,manifest=manifest,program=PROGRAM) as f:
        # Real independent validation, signing, registration and automatic planner resume.
        for _ in range(20):
            implementation=f.enrollment.advance(f.child)
            if implementation:break
            time.sleep(.1)
        assert implementation
        resumed=f.flow.call('PUT','/production-batch-queue',{})
        assert resumed['stage']=='planning-checks',resumed
        entry=f.manager.call('GET','/resolve/batch-utilities')[f.tool]
        entry=disposable_tools.load(root/'repo',f.tool,entry)
        assert entry['disposable']['requirements']==REQUIREMENTS
        # Use the actual guest dispatch, with a separate isolated Core binding. No fixture action is added.
        from git_pin import hub
        guest=root/'test-slot';guest.mkdir()
        guest_repo=guest/'repository'
        (guest_repo/'.ascin/logs').mkdir(parents=True)
        (guest_repo/'.ascin/logs/novel-check-observations.jsonl').write_text(
            json.dumps({'issue':'new-runtime-test','batch':'two-member-batch','message':'member-log'})+'\n'+
            json.dumps({'issue':'another-case','message':'other-member'})+'\n')
        operator=secrets.token_hex(32)
        with hub(root/'repo',guest/'state',operator_token=operator) as api:
            (guest/'service.token').write_text(operator)
            (guest/'host.json').write_text(json.dumps({'port':int(api.url.rsplit(':',1)[1]),'repository':str(guest_repo)}))
            binding={'issue':'new-runtime-test','batch':'two-member-batch','hub':api('/hub')['hub'],
                     'target':{'fresh_target':guest.name,'release':'combined-candidate'},'recipe':{'sha256':'frozen'}}
            request={'id':'generated','operation':'utility','tool':f.tool,'arguments':{'left':'written-by-generated-tool','right':'written-by-generated-tool'}}
            call='test-'+digest([binding,request])[:40]
            tool_binding={**binding,'tool':entry['implementation'],'call':call,'arguments':request['arguments']}
            def execute_operation(ident,operation):
                return acceptance_program.guest_result(dispatch(guest,'batch-tool-step',[tool_binding,REQUIREMENTS,ident,operation]))
            def run_tool():
                return disposable_tools.execute(root/'repo',f.manager,{f.tool:entry},binding,call,request,
                    run=acceptance_program.run,execute_operation=execute_operation,retain=write_once,directory=root/'program-ledger')
            result=run_tool()
            assert result['fields']=={'matches':True},result
            assert len(json.dumps(result).encode())>acceptance_program.MAX_MESSAGE
            assert len(result['receipts'])==7
            assert result['receipts'][5]['result']['status']==403
            assert run_tool()==result # Stable retry uses actual operation receipts.
            assert api('/jobs/generated-'+call[-24:]+'/messages')[0]['body']['value']=='written-by-generated-tool'
            other={**tool_binding,'hub':'wrong-hub'}
            try:dispatch(guest,'batch-tool-step',[other,REQUIREMENTS,'wrong',{'id':'bad','operation':'restart'}])
            except ValueError:pass
            else:raise AssertionError('wrong guest accepted')
            try:execute_operation('bad',{'id':'bad','operation':'request','identity':'operator','method':'PUT','path':'/jobs/escape/../secret','body':{}})
            except ValueError:pass
            else:raise AssertionError('undeclared API path accepted')
            from types import SimpleNamespace
            from urllib.error import URLError
            def unavailable(*args):
                raise URLError('temporary isolated transport failure')
            broker=disposable_tools.Broker(SimpleNamespace(call=unavailable),guest,tool_binding,REQUIREMENTS,lambda _:None)
            for method,kind in [('GET',acceptance_program.RetryableRead),('PUT',acceptance_program.UncertainWrite)]:
                path='/jobs/controlled/messages' if method=='GET' else '/jobs/controlled'
                try:broker.execute('transient',{'id':'transient','operation':'request','identity':'operator','method':method,'path':path})
                except kind:pass
                else:raise AssertionError('transport failure lost its recovery classification')
            # Outer acceptance needs no preexisting observation. The registered tool produces it.
            source="""import json,sys
json.loads(sys.stdin.readline())
print(json.dumps(REQUEST),flush=True)
r=json.loads(sys.stdin.readline())
assert r['fields']['matches']
print(json.dumps({'assertions':[{'id':'generated-test','passed':True,'evidence':['generated']}]}),flush=True)
""".replace('REQUEST',repr(request))
            checked=acceptance_program.run(source,binding,['generated-test'],execute=lambda *_:None,
                retain=write_once,directory=root/'acceptance',utility=lambda *_:result)
            assert checked[0]['receipts'][0]['result']['receipts']==result['receipts']
            # Exercise the normal BatchTargets entry point, including its automatic result inbox.
            from types import SimpleNamespace
            target=object.__new__(BatchTargets)
            policy={'hub':binding['hub'],'identities':{}}
            target.core=f.manager
            target.git=SimpleNamespace(repository=root/'repo')
            target.program_policy=lambda:policy
            target.guest_pool=lambda:True
            selection=binding['target'] | {'target_hub':binding['hub']}
            class Guest:
                def call(self,method,path,body=None):
                    return api(path,body if method=='PUT' else None)
                def rpc(self,operation,*args):
                    if operation=='batch-program-ready':return True
                    return dispatch(guest,operation,list(args))
            target.installed_target=lambda *args:(Guest(),selection)
            artifact=f.manager.call('PUT','/invocations/generated-acceptance-program',{
                'job':f.author,'tool':'artifact.put.v1','input':{'content':source,'sha256':hashlib.sha256(source.encode()).hexdigest()}})
            while artifact['state'] in ('queued','running'):
                time.sleep(.05);artifact=f.manager.call('GET','/invocations/generated-acceptance-program')
            ref=artifact['result']
            target.open=lambda *args:None
            target.native=SimpleNamespace(read_probe_artifact=lambda *args:source.encode())
            target.plan_path=lambda batch:root/'plan.json'
            requirements=[{'operation':'utility','tool':f.tool}]
            plan={'program_policy_sha256':digest(policy),'activation':'installed-selection','recipes':{
                'members':{binding['issue']:{'program':ref,'program_requirements':requirements}},
                'program_utilities':{f.tool:entry}}}
            write_once(root/'plan.json',plan)
            member={'issue':binding['issue'],'batch_acceptance':{'plan':{'assertions':['generated-test']}}}
            batch={'id':binding['batch'],'members':[member],'proof':{
                'verify':{'id':'verified','result':{'deferred_programs':{binding['issue']:{}}}},
                'prepare':{'id':'prepared','result':{'selected':selection}}}}
            actual=target.test_program('normal-native-path',{'member':binding['issue'],'recipe':ref,'verification':'verified'},batch)
            assert actual['passed'] and actual['batch_acceptance']['steps'][0]['passed']
            packets=f.manager.call('GET','/jobs/'+actual['batch_acceptance']['results_inbox']+'/messages')
            assert len(packets)==1 and packets[0]['body']['criterion']=='generated-test'
            assert packets[0]['body']['result']==actual['batch_acceptance']['steps'][0]
        changed=copy.deepcopy(entry);changed['disposable']['sha256']='0'*64
        try:disposable_tools.source(root/'repo',changed)
        except ValueError:pass
        else:raise AssertionError('changed tool source accepted')
    print('Generated tool registered automatically, collected its own real guest observations, denied unauthorized reads, replayed and supplied acceptance/inbox evidence.')

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as folder:
        exercise(Path(folder))
