"""Real isolated Core utility lifecycle; managed occurrence linkage is a fixture."""
from contextlib import closing, contextmanager
import difflib
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from git_pin import HUB, PROJECT, hub
sys.path.insert(0,str(PROJECT/'flow'))
from ascin_flow import Client, Flow, digest, encode, open_store
from utility_enrollment import Enrollment
from acceptance_program import FixtureBroker, checked_fixture_policy, check_fixture_readiness, run, use_utility, validate_requirements
import callback_inbox as inbox
import originating_thread as thread
from disposable_setup import program_policy
from native_batch import BatchTargets, write_once
from native_receiver import NativeTargets
from enroll import credential, enroll, DISPOSABLE_BATCH_OPERATIONS
from scenario_flow import fixture_issue


@contextmanager
def utility_fixture(root, *, manifest=None, program=None, operator_token=None, shared=False):
    """Admit one frozen utility child and yield its private Core/Flow services."""
    repo,state = root/'repo',root/'state'
    repo.mkdir()
    def git(*args):
        return subprocess.check_output(['git','-C',str(repo),*args],text=True,stderr=subprocess.DEVNULL).strip()
    git('init','-qb','main')
    git('config','user.name','Isolated test')
    git('config','user.email','test@localhost')
    (repo/'README').write_text('Isolated utility registration fixture.\n')
    git('add','README');git('commit','-qm','Initial fixture')
    private,public = root/'signer.pem',root/'signer.pub'
    subprocess.run(['openssl','genpkey','-algorithm','ED25519','-out',private],check=True)
    subprocess.run(['openssl','pkey','-in',private,'-pubout','-out',public],check=True)
    os.environ['ASCIN_TOOL_APPROVAL_KEY'] = str(public)
    os.environ['ASCIN_CODEX_BIN'] = '/bin/false'
    host = root/'disposable-host'
    host.mkdir()
    os.environ['ASCIN_HOST_ROOT'] = str(host)
    with hub(repo,state,operator_token=operator_token) as api:
        class Manager:
            def call(self,method,path,body=None):
                assert method in ('GET','PUT')
                return api(path,(body if body is not None else {}) if method == "PUT" else None)
        manager = Manager()
        manager.url = api.url
        token = secrets.token_hex(32)
        api('/participants/independent-utility-validator',{'role':'tester.v1','receiver':'ascin.coordination',
            'token_sha256':hashlib.sha256(token.encode()).hexdigest()})
        tester = Client(api.url,token)
        enrollment = Enrollment(manager,tester,private)
        def invoke(ident,job,tool,inputs):
            receipt = api('/invocations/'+ident,{'job':job,'tool':tool,'input':inputs})
            deadline = time.monotonic()+30
            while receipt['state'] in ('queued','running') and time.monotonic()<deadline:
                time.sleep(.03);receipt=api('/invocations/'+ident)
            assert receipt['state']=='succeeded',receipt
            return receipt
        keys=root/'registered-identities'
        enroll(api.url,keys,json.loads((PROJECT/'flow/patch-maintenance.json').read_text()),admin=manager)
        flow=Client(api.url,(keys/'flow-route').read_text().strip())
        flow.call('PUT','/jobs/flow-deployment',{'receiver':'flow','job_type':'ascin.monitor.v1'})
        intake='utility-member-intake'
        api('/jobs/'+intake,{'receiver':'flow','job_type':'ascin.monitor.v1'})
        issue='member-needing-utility'
        started=api('/invocations/'+issue,{'job':intake,'tool':'flow.start.v1','input':{'request':'Prove the frozen case receipt comparison.'}})
        assert started['state']=='remote-queued',started
        author='utility-source-review'
        opened=api('/jobs/'+author,{'receiver':'ascin.coordination','job_type':'ascin.case.v1'})
        base=opened['source_commits']['coordination-source']
        tool='utility.match-observation.v1'
        assert manager.call('GET','/resolve/batch-utilities') == {}
        patch=''
        for name in ('definition.json','entry.py') + (('program.py',) if program is not None else ()):
            relative=f'utilities/{tool}/{name}'
            content=program if name=='program.py' else (PROJECT/relative).read_text()
            if name=='definition.json' and manifest is not None:
                content=json.dumps(manifest,indent=2)+'\n'
            patch+=''.join(difflib.unified_diff([],content.splitlines(True),fromfile='/dev/null',tofile='b/'+relative))
        def artifact(ident,content):
            return invoke(ident,author,'artifact.put.v1',{'content':content,'sha256':hashlib.sha256(content.encode()).hexdigest()})['result']
        regression=artifact('utility-independent-regression',
            "import json,subprocess,sys\nfrom pathlib import Path\nentry=Path('utilities/utility.match-observation.v1/entry.py')\n"
            "for left,right,expected in [('same','same',True),('saved','neighbor',False)]:\n"
            " r=subprocess.run([sys.executable,str(entry)],input=json.dumps({'input':{'left':left,'right':right}}),text=True,capture_output=True,check=True)\n"
            " assert json.loads(r.stdout)=={'matches':expected}\n")
        proposed=artifact('utility-authored-patch',patch)
        checked=invoke('utility-independent-review',author,'case.check.v1',{'regression':regression,'patch':proposed})
        assert checked['result']['passed'] is True,checked
        report={'id':'utility-review-report'}
        # Freeze the upstream accepted snapshot. Core must consume its Tester-authored
        # request itself before any combined planner exists; the child is never supplied here.
        request={'utility':tool,'issue':issue,'assertion':'notice-preserves-case',
                 'purpose':'Compare the registered case packet with its frozen expected reference.'}
        member={'issue':issue,'disposable_acceptance':'member-accepted','disposable_verification':'member-observed',
                'batch_acceptance':{'plan':{'assertions':['notice-preserves-case']},'utility_requests':[request]}}
        members=[member]
        if shared:
            request['dependencies']=[{'issue':issue,'assertions':['notice-preserves-case']},
                {'issue':'second-frozen-member','assertions':['second-requirement']}]
            members.append({'issue':'second-frozen-member','disposable_acceptance':'second-accepted','disposable_verification':'member-observed',
                'batch_acceptance':{'plan':{'criterion':'Preserve the independent second member requirement.',
                    'assertions':['second-requirement']}}})
        job = 'frozen-test-batch'
        api('/jobs/'+job,{'receiver':'ascin.coordination','job_type':'ascin_maintenance_batch'})
        with closing(sqlite3.connect(state/'coordination.sqlite')) as db,db:
            db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES('member-observed','maintenance.observe.v1','succeeded',?,'{}',?)",
                       (author,json.dumps({'installed_checks':{'recipe':None},'probe_result':{}})))
            db.execute('INSERT INTO production_batches(id,request,members,disposable_revision,production_revision,stage,proof) VALUES(?,?,?,?,?,?,?)',
                ('waiting-batch',json.dumps({'workflow_version':2,'batch_job':job,'revision':5}),json.dumps(members),1,1,'planning-checks',json.dumps({'compose':{'id':checked['id']},'source':checked['result']['commit']})))
        held=flow.call('PUT','/production-batch-queue',{})
        assert held['id']=='waiting-batch' and held['stage']=='queued',held
        assert held['proof']['awaiting_utility']==tool
        dependency=held['proof']['utility_requests'][tool]
        child=dependency['case']
        if shared:
            assert dependency['dependencies']==request['dependencies']
            assert dependency['binding']=={'revision':5,'source':checked['result']['commit']}
        assert dependency['report']=='member-accepted' and dependency['occurrence'] is None
        assert api('/invocations/'+child)['tool']=='flow.start.v1'
        assert api('/invocations/'+child)['job']['id']==intake
        assert flow.call('PUT','/production-batch-queue',{})['proof']['utility_requests'][tool]['case']==child
        # Only the utility child's managed role/report linkage is seeded. Source review,
        # independent tool validation, activation and all use receipts are real Core operations.
        with closing(sqlite3.connect(state/'coordination.sqlite')) as db,db:
            db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'case.report.v1','succeeded',?,'{}',?)",
                       (report['id'],author,json.dumps({'outcome':'passed','evidence':[checked['id']]})))
            for ident,role,worker,parent,report_id in (
                ('utility-tester','tester.flow.v1','tester-worker',None,None),
                ('utility-coder','coder.flow.v1','coder-worker','utility-tester',None),
                ('utility-reviewer','reviewer.flow.v1','reviewer-worker','utility-coder',report['id'])):
                db.execute('INSERT INTO occurrences VALUES(?,?,?,?,?,?,?,?)',
                    (ident,child,parent,'fixture-definition','fixture-dispatcher',worker,json.dumps({'role':role}),report_id))
            for assignment,invocation in (('utility-tester',regression['invocation']),('utility-coder',proposed['invocation']),('utility-reviewer',checked['id'])):
                db.execute('INSERT INTO assignment_calls(assignment,invocation) VALUES(?,?)',(assignment,invocation))
        # Let the normal Flow receiver admit the child that Core opened. Restore the
        # preceding role milestones from this fixture, then run the ordinary scheduler.
        isolated_route=json.loads((PROJECT/'flow/maintenance.json').read_text())
        receiver=Client(api.url+'/receivers/flow',(keys/'flow-receiver').read_text().strip())
        with closing(open_store(root/'flow.sqlite')) as store:
            scheduler=Flow(store,flow,receiver,isolated_route,flow)
            scheduler.utility_enrollment=enrollment
            deadline=time.monotonic()+30
            while time.monotonic()<deadline:
                scheduler.receive()
                child_row=store.execute('SELECT definition FROM issues WHERE id=?',(child,)).fetchone()
                if child_row:break
                time.sleep(.03)
            assert child_row, 'Flow did not admit the utility case'
            after_review=json.loads(child_row['definition'])['steps']['Reviewer']['passed']
            assert after_review=='EnrollUtility'
            with store:
                store.execute("UPDATE issues SET state='accepted' WHERE id=?",(issue,))
                store.execute('UPDATE issues SET stage=? WHERE id=?',(after_review,child))
            yield SimpleNamespace(
                api=api,manager=manager,flow=flow,keys=keys,author=author,checked=checked,
                state=state,tool=tool,child=child,enrollment=enrollment,git=git,base=base,
                held=held,scheduler=scheduler,store=store,private=private,tester=tester,
                receiver=receiver,isolated_route=isolated_route)


def exercise(root):
    with utility_fixture(root,shared=True) as fixture:
        api=fixture.api
        manager=fixture.manager
        flow=fixture.flow
        keys=fixture.keys
        author=fixture.author
        checked=fixture.checked
        state=fixture.state
        tool=fixture.tool
        child=fixture.child
        enrollment=fixture.enrollment
        git=fixture.git
        base=fixture.base
        held=fixture.held
        scheduler=fixture.scheduler
        store=fixture.store

        deadline=time.monotonic()+30
        while time.monotonic()<deadline:
            scheduler.tick()
            progress=store.execute('SELECT state,detail FROM issues WHERE id=?',(child,)).fetchone()
            if progress['state']=='accepted':break
            assert progress['state']=='waiting',dict(progress)
            time.sleep(.03)
        assert progress['state']=='accepted',dict(progress)
        implementation=manager.call('GET','/resolve/batch-utilities')[tool]['implementation']
        resumed=flow.call('PUT','/production-batch-queue',{})
        assert resumed['id']==held['id'] and resumed['stage']=='planning-checks',resumed
        assert resumed['members']==held['members'] and resumed['request']==held['request']
        assert resumed['proof']['source']==held['proof']['source']
        assert resumed['proof']['utility_requests'][tool]['implementation']==implementation
        assert 'awaiting_utility' not in resumed['proof']
        replayed=Client(api.url,(keys/'flow-route').read_text().strip()).call('PUT','/production-batch-queue',{})
        assert replayed['stage']=='planning-checks' and replayed['decision']==resumed['decision']
        catalog=api('/resolve/batch-utilities')
        assert catalog[tool]['implementation']==implementation
        revision=api('/tool-revisions/'+implementation['revision'])
        assert revision['validations'],revision
        # Consume two scope-bound observations through the real Batch Test Acceptor utility bridge.
        binding={'issue':'member-in-scope','batch':'waiting-batch','target':{'generation':7},'recipe':'reviewed-program'}
        completed={}
        for name in ('saved','observed'):
            observed=api('/invocations/'+checked['id'])
            assert observed['job']['id']==author and observed['result']['passed'] is True
            completed[name]={'id':observed['id'],'request':{'operation':'request'},
                             'result':{'body':{'reference':observed['result']['commit']}}}
        request={'id':'compare','operation':'utility','tool':tool,'arguments':{
            'left':{'from':'saved','field':'reference'},'right':{'from':'observed','field':'reference'}}}
        deadline=time.monotonic()+15
        while True:
            try:result=use_utility(manager,catalog,binding,'acceptor-compare',request,completed);break
            except TimeoutError:
                assert time.monotonic()<deadline;time.sleep(.03)
        assert result['fields']=={'matches':True},result
        assert result['observations']==[checked['id'],checked['id']]
        receipt=api('/invocations/'+result['utility']['receipt'])
        assert receipt['implementation']=={key:implementation[key] for key in ('revision','commit')}
        with closing(sqlite3.connect(state/'coordination.sqlite')) as db:
            consumed=json.loads(db.execute('SELECT input FROM calls WHERE id=?',(receipt['id'],)).fetchone()[0])
            validator=db.execute("SELECT caller FROM calls WHERE tool='tool.check.v1' AND state='succeeded'").fetchall()
        assert consumed=={'left':checked['result']['commit'],'right':checked['result']['commit']}
        assert validator==[('participant:independent-utility-validator',)],validator
        denied=json.loads(json.dumps(request))
        denied['arguments']['left']['from']='neighbor-case'
        try:
            use_utility(manager,catalog,binding,'denied',denied,completed)
        except ValueError:
            pass
        else:
            raise AssertionError('utility accepted an observation outside the scoped program')
        assert enrollment.advance(child)==implementation
        assert use_utility(manager,catalog,binding,'acceptor-compare',request,completed)==result
        prove_inbox_program(root,api,manager,catalog,tool,resumed)
        bindings=api('/tool-bindings/ascin.coordination')
        assert len(bindings)==1 and bindings[0]['generation']==1,bindings
        assert git('rev-parse','main')==base, 'isolated canonical main changed'
        with closing(sqlite3.connect(state/'coordination.sqlite')) as db:
            assert db.execute("SELECT count(*) FROM calls WHERE tool IN ('maintenance.batch-publish.v1','maintenance.batch-promote.v1')").fetchone()[0]==0
        print('Automatic frozen-member utility child dispatch/resume and isolated enrollment passed: real source regression, independent validator, signed activation, registry readback, scoped Batch Test Acceptor bridge use and idempotent replay.')


def installed_program_target(root, manager, batch, reader_token):
    # Represent the installer's confirmed selection for the actual running test binary.
    # BatchTargets.current and NativeTargets.inspect independently read these files and /hub.
    host = root/'disposable-host'
    state = manager.call('GET', '/hub')
    with HUB.open('rb') as binary:
        artifact = hashlib.file_digest(binary, 'sha256').hexdigest()
    manifest = {'source':{'commit':batch['proof']['source']}, 'artifact_sha256':artifact}
    record = {'manifest':manifest, 'manifest_sha256':digest(manifest)}
    selection = {'release_id':'isolated-release', 'generation':7, 'schema_version':state['schema_version'],
                 'dataset_id':'isolated-data', 'artifact_sha256':artifact, 'manifest_sha256':digest(manifest),
                 'release_evidence_sha256':digest(record)}
    write_once(host/'journal.json', {'pending':None, 'selected':selection})
    write_once(host/'host.json', {'port':int(manager.url.rsplit(':', 1)[1])})
    write_once(host/'releases'/(digest(record)+'.json'), record)
    (host/'artifacts').mkdir()
    (host/'artifacts'/artifact).symlink_to(HUB)
    os.link(reader_token, host/'service.token')
    targets = object.__new__(BatchTargets)
    targets.core = manager
    targets.native = object.__new__(NativeTargets)
    targets.native.core = manager
    targets.host, targets.side, targets.ledger = host, 'disposable', root/'batch-ledger'
    return targets


def prove_inbox_program(root,api,manager,catalog,tool,batch):
    keys=root/'registered-identities'
    enroll(api.url,keys,json.loads((PROJECT/'flow/patch-maintenance.json').read_text()),admin=manager)
    reader_token=credential(keys,inbox.ACCEPTANCE_SENDER)
    api('/participants/'+inbox.ACCEPTANCE_SENDER,{'role':'monitor.v1','receiver':'flow',
        'token_sha256':hashlib.sha256(reader_token.encode()).hexdigest()})
    owner=Client(api.url,reader_token)
    job=inbox.ACCEPTANCE_JOB
    owner.call('PUT','/jobs/'+job,{'job_type':'ascin.monitor.v1','receiver':'flow'})
    targets=installed_program_target(root,manager,batch,keys/'flow-route')
    target=targets.current(targets.host,'isolated-prepare')[1]
    binding={'issue':batch['members'][0]['issue'],'batch':batch['id'],'target':target}
    assertion=batch['members'][0]['batch_acceptance']['plan']['assertions'][0]
    packet_id='frozen-case-notice'
    folder=targets.host/'flow'/thread.DISPOSABLE_SETUP
    hub_id=api('/hub')['hub']
    write_once(folder/'fixture.json',{'core':api.url,'hub':hub_id,'notices':{
        'acceptance':{'sender':inbox.ACCEPTANCE_SENDER,'job':job,'credential_file':str(keys/inbox.ACCEPTANCE_SENDER)}}})
    write_once(folder/'programs.json',program_policy(keys,hub_id,folder))
    targets.policy={}
    policy=targets.program_policy()
    requirements=validate_requirements([
        {'operation':'request','identity':'acceptance','method':'GET','route':'acceptance-inbox-latest'},
        {'operation':'utility','tool':tool}],policy,{},catalog)
    check_fixture_readiness(policy,requirements)
    program="""import json,sys,hashlib
contract=json.loads(sys.stdin.readline())
assert contract['assertions']==[ASSERTION]
assert contract['binding']['issue']==MEMBER
b=contract['binding']
CASE='scenario-flow-'+hashlib.sha256(json.dumps([b['batch'],b['issue'],b['target'],b['recipe']],sort_keys=True,separators=(',',':')).encode()).hexdigest()[:40]
def call(message):
 print(json.dumps(message),flush=True)
 return json.loads(sys.stdin.readline())
notice=call({'id':'notice','operation':'request','identity':'acceptance','method':'GET','path':PATH})
assert notice['status']==200,notice
assert notice['body']['body']=={'issue':CASE,'assertion':ASSERTION,'value':'approved-case-data'}
matched=call({'id':'compare','operation':'utility','tool':TOOL,'arguments':{
 'left':{'from':'notice','field':'id'},'right':PACKET}})
assert matched['fields']['matches'] is True
print(json.dumps({'assertions':[{'id':ASSERTION,'passed':True,'evidence':[EVIDENCE]}]}),flush=True)
"""
    latest=f'/jobs/{job}/latest/{thread.ACCEPTANCE_TOPIC}'
    constants={'ASSERTION':assertion,'PATH':latest,'TOOL':tool,
               'PACKET':packet_id,'EVIDENCE':'compare','MEMBER':binding['issue']}
    def source(**changes):
        values={**constants,**changes}
        return '\n'.join(f'{key}={value!r}' for key,value in values.items())+'\n'+program
    script=source()
    artifact_id='frozen-tester-program'
    ref=api('/invocations/'+artifact_id,{'job':'utility-source-review','tool':'artifact.put.v1','input':{
        'content':script,'sha256':hashlib.sha256(script.encode()).hexdigest()}})
    while ref['state'] in ('queued','running'):
        time.sleep(.03);ref=api('/invocations/'+artifact_id)
    assert ref['state']=='succeeded',ref
    binding['recipe']=ref['result']
    fixture=fixture_issue({**binding,'combined_recipe':binding['recipe']})
    for ident,case,topic in ((packet_id,fixture,thread.ACCEPTANCE_TOPIC),('private-neighbor','different-case','neighbor-notice'),
                            ('newer-on-same-topic','different-case',thread.ACCEPTANCE_TOPIC)):
        owner.call('PUT',f'/jobs/{job}/messages/{ident}',{'topic':topic,'body':{
            'issue':case,'assertion':assertion,'value':'approved-case-data'}})
    assert owner.call('GET',latest)['id']=='newer-on-same-topic'
    directory=root/'sandboxed-acceptance'
    broker=FixtureBroker(manager,policy,binding,directory,write_once,requirements=requirements)
    def utility(*args):
        return use_utility(manager,catalog,binding,*args)
    def execute(script,ledger):
        deadline=time.monotonic()+15
        while True:
            try:return run(script,binding,[assertion],execute=broker.execute,retain=write_once,directory=ledger,utility=utility)
            except TimeoutError:
                assert time.monotonic()<deadline;time.sleep(.03)
    result=execute(source(),directory)
    assert len(result)==1 and result[0]['id']==assertion and result[0]['passed'] is True,result
    receipts=result[0]['receipts']
    assert [r['request']['operation'] for r in receipts]==['request','utility'],receipts
    assert receipts[0]['result']['body']['id']==packet_id
    operation=api('/invocations/'+receipts[1]['result']['utility']['receipt'])
    assert operation['state']=='succeeded' and operation['implementation']['revision']==catalog[tool]['implementation']['revision']
    broker=FixtureBroker(manager,policy,binding,directory,write_once,requirements=requirements)
    assert execute(source(),directory)==result
    for name,changes in (('wrong-case',{'PATH':f'/jobs/{job}/latest/neighbor-notice'}),
                         ('missing-case',{'PATH':f'/jobs/{job}/latest/missing-notice'}),
                         ('wrong-assertion',{'ASSERTION':'wrong-assertion'}),
                         ('wrong-packet',{'PACKET':'private-neighbor'}),
                         ('missing-evidence',{'EVIDENCE':'absent-operation'})):
        try:execute(source(**changes),root/name)
        except ValueError:
            pass
        else:raise AssertionError('sandboxed test accepted '+name)
    write_once(targets.plan_path(batch), {'program_policy_sha256':digest(checked_fixture_policy(policy,requirements)),
        'recipes':{'members':{binding['issue']:{'program_requirements':requirements}},'program_utilities':catalog}})
    prove_final_gate(root,api,batch,binding,targets,keys)
    print('Sandboxed Tester program proved exact frozen case/assertion via registered scoped inbox, dynamically enrolled utility, operation receipt, replay and wrong/missing evidence rejection.')


def prove_final_gate(root,api,batch,binding,targets,keys):
    """Fixture-transition unrelated deployment/provisioning; exercise both real gates."""
    flow=Client(api.url,(keys/'flow-route').read_text().strip())
    fields=DISPOSABLE_BATCH_OPERATIONS['batch-test-program']
    api('/connectors/flow/operations/maintenance.batch-test-program.v1',{
        'description':'Execute the reviewed isolated acceptance program',
        'input_schema':{'type':'object','properties':{name:{'type':kind} for name,kind in fields.items()},
                        'required':list(fields),'additionalProperties':False},'output_schema':{'type':'object'}})
    receiver=Client(api.url+'/receivers/flow',(keys/'flow-receiver').read_text().strip())
    issue=binding['issue'];recipe=binding['recipe'];verification='combined-verified'
    proof=json.loads(json.dumps(batch['proof']))
    proof.update({'prepare':{'id':'isolated-prepare','result':{'selected':binding['target']}},
        'verify':{'id':verification,'result':{'deferred_programs':{issue:{'program':recipe}},'member_results':{}}},
        'program_request':{'member':issue,'recipe':recipe,'report':'isolated-program-request'}})
    with closing(sqlite3.connect(root/'state/coordination.sqlite')) as db,db:
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'maintenance.batch-verify.v1','succeeded','flow-deployment','{}',?)",
                   (verification,json.dumps(proof['verify']['result'])))
        db.execute("UPDATE production_batches SET stage='acceptance-testing',proof=? WHERE id=?",(json.dumps(proof),batch['id']))
    waiting=flow.call('PUT','/production-batch-queue',{})
    assert waiting['stage']=='acceptance-testing',waiting
    for _ in range(20):
        claimed=receiver.call('POST','/claim')
        assert claimed, 'Core did not dispatch the acceptance program'
        if claimed['tool']=='maintenance.batch-test-program.v1':
            assert claimed['input']=={'batch':batch['id'],'member':issue,'verification':verification,'recipe':recipe},claimed
            # Exercise ordinary receiver dispatch, artifact read, installed selection checks, the
            # broker and executable. Registry work may be queued on the first call.
            deadline=time.monotonic()+30
            while True:
                try:
                    native=targets.run(claimed)
                    break
                except TimeoutError:
                    assert time.monotonic()<deadline
                    time.sleep(.1)
            assert native['passed'] and native['verification']==verification, native
            assert native['batch_acceptance']['recipe']==recipe and native['batch_acceptance']['target']==binding['target']
            receiver.call('PUT','/outcomes/'+claimed['id'],{'attempt':claimed['attempt'],'outcome':native})
            native_id=claimed['id'];break
        # These earlier remote intake/status requests are unrelated to the receipt gate.
        receiver.call('PUT','/outcomes/'+claimed['id'],{'attempt':claimed['attempt'],'outcome':{'state':'waiting'}})
    else:raise AssertionError('did not reach the program receiver operation')
    combined=flow.call('PUT','/production-batch-queue',{})
    assert combined['stage']=='combined-accepting',combined
    assert combined['proof']['program_results'][issue]['state']=='succeeded',combined
    occurrence=combined['decision']['occurrence']
    job='combined-gate-acceptor'
    api('/jobs/'+job,{'receiver':'ascin.coordination','job_type':'ascin.case.v1'})
    checkpoint=json.loads(json.dumps(combined['proof']))
    with closing(sqlite3.connect(root/'state/coordination.sqlite')) as db,db:
        # Model only the unrelated role provisioner handoff. No report or inspection is fabricated.
        db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,'agent.provision.v1','succeeded',?,'{}','{}')",(occurrence,job))
        db.execute('INSERT INTO assignments(invocation,settings,completion_tool) VALUES(?,?,?)',(occurrence,'{}','case.report.v1'))
        db.execute('INSERT INTO occurrences VALUES(?,?,NULL,?,?,?,?,NULL)',
                   (occurrence,verification,'fixture-provisioning','flow-route','fixture-acceptor',json.dumps({'role':'batch-test-acceptor.flow.v2'})))
    def invoke(ident,tool,inputs):
        with closing(sqlite3.connect(root/'state/coordination.sqlite')) as db,db:
            db.execute('INSERT INTO assignment_calls(invocation,assignment) VALUES(?,?)',(ident,occurrence))
        receipt=api('/invocations/'+ident,{'job':job,'tool':tool,'input':inputs})
        deadline=time.monotonic()+10
        while receipt['state'] in ('queued','running') and time.monotonic()<deadline:
            time.sleep(.03);receipt=api('/invocations/'+ident)
        assert receipt['state']=='succeeded',receipt
        return receipt['id']
    for mode in ('missing','stale','wrong','correct'):
        current=json.loads(json.dumps(checkpoint))
        program=current['program_results'][issue]
        if mode=='missing':current['program_results']={}
        if mode=='stale':program['verification']='older-verification'
        if mode=='wrong':program['id']='utility-independent-review'
        with closing(sqlite3.connect(root/'state/coordination.sqlite')) as db,db:
            db.execute("UPDATE production_batches SET stage='combined-accepting',proof=? WHERE id=?",(json.dumps(current),batch['id']))
            db.execute('UPDATE occurrences SET report=NULL WHERE id=?',(occurrence,))
        inspected=[invoke('gate-'+mode+'-verify','receipt.inspect.v1',{'invocation':verification})]
        if mode!='missing':inspected.append(invoke('gate-'+mode+'-program','receipt.inspect.v1',{'invocation':program['id']}))
        invoke('gate-'+mode+'-report','case.report.v1',{'outcome':'passed','detail':'Check the frozen case program and exact receipt.','evidence':inspected})
        advanced=flow.call('PUT','/production-batch-queue',{})
        expected='publication-readiness' if mode=='correct' else 'rejected'
        assert advanced['stage']==expected,(mode,advanced)
    assert api('/invocations/'+native_id)['result']==native
    print('Real Core receiver and final combined-acceptor gates rejected missing/stale/wrong evidence and advanced the exact sandbox receipt only to publication-readiness.')


if __name__=='__main__':
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
