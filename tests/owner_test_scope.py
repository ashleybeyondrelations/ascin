"""Owner-scoped effective test requirements on a retained frozen batch, via real Core HTTP."""
import copy, hashlib, json, os, sqlite3, subprocess, sys, tempfile, time
from contextlib import ExitStack
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'flow'),str(ROOT/'tests')]
from git_pin import hub,fixture_repository

def call(api, token, path, body=None):
    req=Request(api.url+path,method='GET' if body is None else 'PUT',data=None if body is None else json.dumps(body).encode(),headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'})
    with urlopen(req,timeout=10) as r:return None if r.status==204 else json.load(r)
def denied(code,fn):
    try:fn()
    except HTTPError as e:assert e.code==code,(e.code,e.read())
    else:raise AssertionError('unexpected approval')
def seed(db,batch,issue, *,tool='utility.fixture.v1',criterion='needs-provider'):
    db.execute("INSERT INTO calls(id,job,tool,state,input,result,caller) VALUES(?, 'origin','flow.start.v1','succeeded','{}','{}','participant:owner')",(issue,))
    member={'issue':issue,'definition':'definition','publication':{'commit':'member-source'},'batch_acceptance':{'plan':{'criterion':'Exact named capability cannot be tested; preserve the remaining test.','assertions':[criterion,'still-required']},'utility_requests':[{'utility':tool,'issue':issue,'assertion':criterion,'purpose':'missing real provider'}]}}
    verification=issue+'-verify'
    db.execute("INSERT INTO calls(id,job,tool,state,input,result,caller) VALUES(?,'origin','maintenance.observe.v1','succeeded','{}',?,'fixture')",(verification,json.dumps({'installed_checks':{'recipe':None},'probe_result':None})))
    member.update(disposable_verification=verification,disposable_acceptance=issue+'-accept',publication_receipt=issue+'-publish')
    proof={'source':'a'*40,'compose':{'id':'compose','state':'succeeded','result':{'commit':'a'*40}},'awaiting_utility':tool,'utility_requests':{tool:{'issue':issue,'assertion':criterion,'case':'unstarted-child','purpose':'No reviewed provider is available','report':'report','occurrence':'planner'}}}
    db.execute('INSERT INTO production_batches VALUES(?,?,?,?,?,?,?,?)',(batch,json.dumps({'batch_job':'draft','revision':20,'workflow_version':4}),json.dumps([member]),1,1,'queued',json.dumps(proof),''))
    return member,proof

def continuation_regression(root):
    """Real queue discovery and replacement occurrence admission, not stage alone.

    Upstream frozen acceptance and the blocked planner/report are retained fixtures;
    owner authentication, effective projection, queue and replacement dispatch are HTTP.
    """
    from enroll import enroll
    root.mkdir()
    repo=fixture_repository(root/'repo');state=root/'core';keys=root/'keys'
    source=subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip()
    with hub(repo,state) as api:
        class Admin:
            def call(self,method,path,body=None):return api(path,{} if method=='PUT' and body is None else body)
        enroll(api.url,keys,{'steps':{},'batch_placement':True},admin=Admin())
        api('/participants/owner',{'role':'maintainer.v1','receiver':'ascin.coordination','token_sha256':hashlib.sha256(b'owner').hexdigest()})
        call(api,'owner','/jobs/origin',{'receiver':'ascin.coordination','job_type':'ascin.maintenance.v3'})
        flow_token=(keys/'flow-route').read_text().strip()
        call(api,flow_token,'/jobs/flow-deployment',{'receiver':'flow','job_type':'ascin.monitor.v1'})
        api('/connectors/flow/operations/maintenance.batch-compose.v2',{'description':'Retained composition fixture','input_schema':{'type':'object'},'output_schema':{'type':'object'}})
        api('/dispatch-origins/flow-route/flow/maintenance.batch-compose.v2',{})

    # Explicit legacy arrays (including repairs) and absent/empty optional metadata
    # keep their distinct representation. Each isolated case dispatches once.
    forms=('absent','empty','legacy','legacy-repair','legacy-null-repair','existing-required','member-origin')
    for form in forms:
        batch='batch-'+form;issue='member-'+form;compose='compose-'+form;prior='planner-'+form
        with sqlite3.connect(state/'coordination.sqlite') as db:
            original,proof=seed(db,batch,issue)
            if form in ('absent','member-origin'):original['batch_acceptance'].pop('utility_requests')
            if form=='empty':original['batch_acceptance']['utility_requests']=[]
            if form=='legacy-repair':original['batch_acceptance']['utility_requests'][0]['repairs']='utility.fixture.v0'
            if form=='legacy-null-repair':original['batch_acceptance']['utility_requests'][0]['repairs']=None
            if form=='existing-required':original['batch_acceptance']['utility_requests'].append(
                {'utility':'utility.other.v1','issue':issue,'assertion':'still-required','purpose':'Independent remaining evidence'})
            original['publication']['commit']=source
            original['source_regressions']=[{'check':'approved-source-check','regression':{'invocation':'approved-regression','sha256':'b'*64,'size':123}}]
            original['evidence_binding']={'receipt':'must-stay-bound'}
            proof['source']=source;proof['compose']['id']=compose;proof['compose']['result']['commit']=source
            proof['utility_requests']['utility.fixture.v1']['occurrence']=None if form=='member-origin' else prior
            # A known independent dependency remains byte-for-byte in the proof.
            proof['utility_requests']['utility.other.v1']={'issue':issue,'assertion':'still-required','implementation':{'revision':'reviewed','commit':source}}
            originals=[original]
            if form=='absent':
                neighbor,_=seed(db,'neighbor-fixture','untouched-neighbor',criterion='neighbor-criterion')
                neighbor['batch_acceptance'].pop('utility_requests')
                db.execute("DELETE FROM production_batches WHERE id='neighbor-fixture'")
                originals.append(neighbor)
            frozen=json.dumps(originals,indent=2)
            request={'batch_job':'draft','revision':20,'workflow_version':4,'definition':'d'*64}
            db.execute('UPDATE production_batches SET request=?,members=?,proof=? WHERE id=?',(json.dumps(request),frozen,json.dumps(proof),batch))
            db.execute("INSERT INTO calls(id,job,tool,state,input,result) VALUES(?,'flow-deployment','maintenance.batch-compose.v2','succeeded','{}',?)",(compose,json.dumps(proof['compose']['result'])))
        with hub(repo,state) as api:
            # The retained original planner has the same source pins as its replacement.
            if form!='member-origin':
                api('/jobs/work-'+prior,{'receiver':'ascin.coordination','job_type':'ascin.case.v1'})
                with sqlite3.connect(state/'coordination.sqlite') as db:
                    db.execute("INSERT INTO calls(id,job,tool,state,input,result,caller) VALUES(?,?,'agent.run.v1','succeeded','{}','{}','participant:flow-route')",(prior,'work-'+prior))
                    report=prior+'-report'
                    db.execute("INSERT INTO calls(id,job,tool,state,input,result) VALUES(?,?,'case.report.v1','succeeded','{}',?)",(report,'work-'+prior,json.dumps({'outcome':'blocked','detail':'unsupported utility','evidence':[]})))
                    db.execute('INSERT INTO occurrences VALUES(?,?,?,?,?,?,?,?)',(prior,compose,None,'d'*64,'flow-route','flow-batch-implementer-v2',json.dumps({'role':'batch-implementer.flow.v2'}),report))
            endpoint='/production-batches/'+batch+'/test-scope/decision-'+form
            proposed=call(api,'owner','/production-batches/'+batch+'/test-scope/'+issue+'/needs-provider')
            approval={'issue':issue,'criterion':'needs-provider','proposal_sha256':proposed['proposal_sha256'],'accept_responsibility':True,'reason':'Only this exact unsupported test is owner-assumed.','remember':False}
            accepted=call(api,'owner',endpoint,approval)
            assert accepted['decision']['status']=='owner-assumed-unproven'
            effective=api('/production-batches/'+batch)
            assert effective['frozen_members']==originals
            assert effective['members'][1:]==originals[1:]
            acceptance=effective['members'][0]['batch_acceptance']
            assert acceptance['plan']['assertions']==['still-required']
            assert acceptance['owner_assumed']==[{'criterion':'needs-provider','receipt':'decision-'+form,'status':'owner-assumed-unproven'}]
            if form in ('absent','member-origin'):assert 'utility_requests' not in acceptance,acceptance
            else:assert acceptance['utility_requests']==([original['batch_acceptance']['utility_requests'][1]] if form=='existing-required' else [])
            assert effective['members'][0]['source_regressions']==original['source_regressions']
            assert effective['proof']['utility_requests']=={'utility.other.v1':proof['utility_requests']['utility.other.v1']}
            queued=call(api,flow_token,'/production-batch-queue',{})
            assert queued['id']==batch and queued['stage']=='planning-checks',queued
            decision=queued['decision'];assert decision['step']=='plan_checks'
            assert decision.get('parent')==(None if form=='member-origin' else prior),decision
            body={'issue':compose,'definition':'d'*64,'role':'batch-implementer.flow.v2','worker':'flow-batch-implementer-v2',
                  'parent':decision.get('parent'),'instructions':json.dumps({'batch':batch,'revision':20,'prior':{'id':compose},'batch_evidence':decision['evidence']})}
            dispatched=call(api,flow_token,'/occurrences/'+decision['occurrence'],body)
            assert dispatched['id']==decision['occurrence'],dispatched
            assert call(api,'owner',endpoint,approval)==accepted
            # A decision cannot be replayed as authorization for another named batch.
            if form!='absent':
                denied(409,lambda:call(api,'owner','/production-batches/batch-absent/test-scope/decision-'+form,approval))
            assert call(api,flow_token,'/occurrences/'+decision['occurrence'],body)['id']==dispatched['id']
        with hub(repo,state) as api:
            assert call(api,'owner',endpoint,approval)==accepted
            assert call(api,flow_token,'/occurrences/'+decision['occurrence'],body)['id']==dispatched['id']
        with sqlite3.connect(state/'coordination.sqlite') as db:
            assert db.execute('SELECT members FROM production_batches WHERE id=?',(batch,)).fetchone()[0]==frozen
            assert db.execute('SELECT count(*) FROM calls WHERE id=?',('decision-'+form,)).fetchone()[0]==1
            assert db.execute('SELECT count(*) FROM occurrences WHERE id=?',(decision['occurrence'],)).fetchone()[0]==1
            db.execute("UPDATE production_batches SET stage='accepted' WHERE id=?",(batch,))

    # Invalid present forms and shared dependencies fail before a waiver can hide
    # them. The failed transaction leaves both frozen bytes and proof untouched.
    for index,value in enumerate((None,{},'invalid',[{'assertion':'needs-provider'}],
            [{'utility':'utility.fixture.v1','issue':'wrong-member','assertion':'needs-provider','purpose':'invalid binding'}])):
        with sqlite3.connect(state/'coordination.sqlite') as db:
            batch='malformed-'+str(index);issue='invalid-'+str(index)
            original,proof=seed(db,batch,issue)
            original['batch_acceptance']['utility_requests']=value
            frozen=json.dumps([original]);raw_proof=json.dumps(proof)
            db.execute('UPDATE production_batches SET members=? WHERE id=?',(frozen,batch))
        with hub(repo,state) as api:
            proposal=call(api,'owner','/production-batches/'+batch+'/test-scope/'+issue+'/needs-provider')
            denied(409,lambda:call(api,'owner','/production-batches/'+batch+'/test-scope/invalid-decision-'+str(index),
                {'issue':issue,'criterion':'needs-provider','proposal_sha256':proposal['proposal_sha256'],'accept_responsibility':True,'reason':'Cannot hide malformed metadata.'}))
        with sqlite3.connect(state/'coordination.sqlite') as db:
            assert db.execute('SELECT members,proof,stage FROM production_batches WHERE id=?',(batch,)).fetchone()==(frozen,raw_proof,'queued')
            assert db.execute('SELECT count(*) FROM calls WHERE id=?',('invalid-decision-'+str(index),)).fetchone()[0]==0
            db.execute("UPDATE production_batches SET stage='accepted' WHERE id=?",(batch,))
    for mode in ('proof-shared','member-shared','other-tool-selected','active-effect','terminal'):
        batch='guard-'+mode;issue='guard-member-'+mode
        with sqlite3.connect(state/'coordination.sqlite') as db:
            original,proof=seed(db,batch,issue)
            if mode=='proof-shared':
                proof['utility_requests']['utility.fixture.v1']['dependencies']=[{'issue':issue,'assertions':['needs-provider','still-required']}]
            if mode=='member-shared':
                original['batch_acceptance']['utility_requests'].append({'utility':'utility.fixture.v1','issue':issue,'assertion':'still-required','purpose':'Shared tool must remain required'})
            if mode=='other-tool-selected':
                proof['utility_requests']['utility.other.v1']={'issue':issue,'assertion':'still-required','dependencies':[{'issue':issue,'assertions':['needs-provider','still-required']}]}
            if mode=='active-effect':
                db.execute("INSERT INTO calls(id,job,tool,state,input) VALUES('unfinished-effect','origin','agent.run.v1','running','{}')")
                db.execute('INSERT INTO occurrences VALUES(?,?,?,?,?,?,?,?)',('unfinished-effect','unstarted-child',None,'d'*64,'flow-route','flow-batch-implementer-v2','{}',None))
            stage='rejected' if mode=='terminal' else 'queued'
            frozen=json.dumps([original]);raw_proof=json.dumps(proof)
            db.execute('UPDATE production_batches SET members=?,proof=?,stage=? WHERE id=?',(frozen,raw_proof,stage,batch))
        with hub(repo,state) as api:
            path='/production-batches/'+batch+'/test-scope/'+issue+'/needs-provider'
            if mode=='terminal':denied(409,lambda:call(api,'owner',path))
            else:
                proposal=call(api,'owner',path)
                denied(409,lambda:call(api,'owner','/production-batches/'+batch+'/test-scope/decision-'+mode,
                    {'issue':issue,'criterion':'needs-provider','proposal_sha256':proposal['proposal_sha256'],'accept_responsibility':True,'reason':'One exact criterion only.'}))
        with sqlite3.connect(state/'coordination.sqlite') as db:
            assert db.execute('SELECT members,proof,stage FROM production_batches WHERE id=?',(batch,)).fetchone()==(frozen,raw_proof,stage)
            assert db.execute('SELECT count(*) FROM calls WHERE id=?',('decision-'+mode,)).fetchone()[0]==0
            db.execute("UPDATE production_batches SET stage='accepted' WHERE id=?",(batch,))

    # Historical decision records cannot narrow a different revision or source.
    for field in ('source','revision','member'):
        with sqlite3.connect(state/'coordination.sqlite') as db:
            request,members,proof=db.execute("SELECT request,members,proof FROM production_batches WHERE id='batch-absent'").fetchone()
            changed_request=json.loads(request);changed_members=json.loads(members);changed_proof=json.loads(proof)
            if field=='source':changed_proof['source']='f'*40
            if field=='revision':changed_request['revision']+=1
            if field=='member':changed_members[0]['publication']['commit']='f'*40
            db.execute("UPDATE production_batches SET request=?,members=?,proof=? WHERE id='batch-absent'",(json.dumps(changed_request),json.dumps(changed_members),json.dumps(changed_proof)))
        with hub(repo,state) as api:denied(409,lambda:api('/production-batches/batch-absent'))
        with sqlite3.connect(state/'coordination.sqlite') as db:
            db.execute("UPDATE production_batches SET request=?,members=?,proof=? WHERE id='batch-absent'",(request,members,proof))
    print('Owner waiver absent/empty/legacy metadata, unchanged frozen bytes, real planner dispatch and malformed rollback passed.')

def exercise(root):
    repo=fixture_repository(root/'repo');state=root/'core'
    with hub(repo,state) as api:
        for principal in ('owner','other','flow-route'):
            api('/participants/'+principal,{'role':'maintainer.v1','receiver':'ascin.coordination','token_sha256':hashlib.sha256(principal.encode()).hexdigest()})
        call(api,'owner','/jobs/origin',{'receiver':'ascin.coordination','job_type':'ascin.maintenance.v3'})
        call(api,'flow-route','/jobs/flow-deployment',{'receiver':'ascin.coordination','job_type':'ascin.maintenance.v3'})
    with sqlite3.connect(state/'coordination.sqlite') as db: original,proof=seed(db,'batch-one','member-one')
    with hub(repo,state) as api:
        path='/production-batches/batch-one/test-scope/member-one/needs-provider'
        proposed=call(api,'owner',path)
        approval={'issue':'member-one','criterion':'needs-provider','proposal_sha256':proposed['proposal_sha256'],'accept_responsibility':True,'reason':'Owner takes this specific unavailable test outside this delivery.','remember':False}
        endpoint='/production-batches/batch-one/test-scope/decision-one'
        denied(403,lambda:call(api,'other',endpoint,approval))
        denied(403,lambda:api(endpoint,approval))
        denied(409,lambda:call(api,'owner',endpoint,{**approval,'accept_responsibility':False}))
        denied(409,lambda:call(api,'owner',endpoint,{**approval,'proposal_sha256':'stale'}))
        
        try: accepted=call(api,'owner',endpoint,approval)
        except HTTPError as e: raise AssertionError(e.read().decode()) from e
        assert accepted['decision']['status']=='owner-assumed-unproven'
        replay=call(api,'owner',endpoint,approval);assert replay==accepted, (replay,accepted)
        denied(409,lambda:call(api,'owner',endpoint,{**approval,'reason':'changed'}))
        batch=api('/production-batches/batch-one');assert batch['stage']=='planning-checks'
        assert batch['frozen_members']==[original]
        assert batch['members'][0]['batch_acceptance']['plan']['assertions']==['still-required']
        assert batch['members'][0]['batch_acceptance']['owner_assumed'][0]['status']=='owner-assumed-unproven'
        assert 'awaiting_utility' not in batch['proof'] and batch['proof']['compose']==proof['compose']
        assert not list(state.glob('project-sources/**/owner-test-exceptions.json'))
    # Restart preserves exactly one receipt and the untouched frozen snapshot.
    with hub(repo,state) as api:
        assert api('/production-batches/batch-one')['members'][0]['batch_acceptance']['plan']['assertions']==['still-required']
    with sqlite3.connect(state/'coordination.sqlite') as db:
        assert db.execute("select count(*) from calls where id='decision-one'").fetchone()[0]==1
        assert json.loads(db.execute("select members from production_batches where id='batch-one'").fetchone()[0])==[original]
        db.execute("update production_batches set stage='accepted' where id='batch-one'")
        seed(db,'batch-two','member-two')
    with hub(repo,state) as api:
        proposal=call(api,'owner','/production-batches/batch-two/test-scope/member-two/needs-provider')
        approval.update(issue='member-two',proposal_sha256=proposal['proposal_sha256'],remember=True)
        accepted=call(api,'owner','/production-batches/batch-two/test-scope/decision-remember',approval)
        assert accepted['policy_file_warning'] is None
        policy=next(state.glob('project-sources/**/owner-test-exceptions.json'));view=json.loads(policy.read_text())
        assert len(view['entries'])==1 and view['entries'][0]['decision']=='decision-remember'
        denied(403,lambda:call(api,'other','/owner-test-policies/member-two/decision-remember/revoke',{'request':'revoke','reason':'other owner'}))
    # A later frozen batch reuses the remembered decision through the real Flow queue,
    # with no owner continuation or manufactured passing test.
    with sqlite3.connect(state/'coordination.sqlite') as db:
        db.execute("update production_batches set stage='accepted' where id='batch-two'")
        seed(db,'batch-three','member-three')
    policy.unlink()
    with hub(repo,state) as api:
        assert policy.is_file(), 'startup did not recover the SourceSet policy file'
        result=call(api,'flow-route','/production-batch-queue',{})
        assert result['id']=='batch-three' and result['stage']=='planning-checks',result
        active=result['proof']['owner_test_exceptions'];assert len(active)==1
        decision=next(iter(active.values()));assert decision['policy']['decision']=='decision-remember'
        assert result['members'][0]['batch_acceptance']['plan']['assertions']==['still-required']
        revoked=call(api,'owner','/owner-test-policies/member-two/decision-remember/revoke',{'request':'revoke','reason':'Owner revokes future reuse.'})
        assert revoked['policy']['revoked'] is True
        assert json.loads(policy.read_text())['entries'][0]['revoked'] is True
        # Revocation affects new applications, not the historical authenticated receipt.
        assert api('/production-batches/batch-two')['members'][0]['batch_acceptance']['owner_assumed']
    with sqlite3.connect(state/'coordination.sqlite') as db:
        db.execute("update production_batches set stage='accepted' where id='batch-three'")
        seed(db,'batch-four','member-four')
    with hub(repo,state) as api:
        result=api('/production-batches/batch-four');assert result['stage']=='queued'
        assert 'owner_test_exceptions' not in result['proof']
    with sqlite3.connect(state/'coordination.sqlite') as db:
        db.execute("update production_batches set stage='accepted' where id='batch-four'")
        _,proof=seed(db,'batch-staged','member-staged')
        proof['prepare']={'state':'succeeded','result':{'selected':{'generation':1}}}
        db.execute("update production_batches set proof=? where id='batch-staged'",(json.dumps(proof),))
    with hub(repo,state) as api:
        denied(409,lambda:call(api,'owner','/production-batches/batch-staged/test-scope/member-staged/needs-provider'))
    # A detached child stops requesting the obsolete gate without cancelling its
    # shared owner job or discarding its source/history. Other cases remain active.
    from ascin_flow import Flow,open_store
    flow=object.__new__(Flow);flow.db=open_store(root/'flow.sqlite')
    for ident,stage,state in [('member-one','Batcher','eligible'),('child','Mediator','waiting'),('other-child','Coder','running')]:
        flow.db.execute("INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail) VALUES(?,'shared-job','request','{}','pin',?,0,?,'')",(ident,stage,state))
    flow.db.commit()
    flow.settle_owner_deferred_utilities({'id':'batch','proof':{'source':'source',
        'owner_deferred_utilities':{'utility':{'case':'child','issue':'member-one','assertion':'criterion'}},
        'owner_test_exceptions':{'decision':{'receipt':'decision','binding':{'batch':'batch','source':'source','member':'member-one','criterion':'criterion'}}}}})
    assert flow.db.execute("select state from issues where id='child'").fetchone()[0]=='deferred'
    assert flow.db.execute("select state from issues where id='member-one'").fetchone()[0]=='eligible'
    assert flow.db.execute("select state from issues where id='other-child'").fetchone()[0]=='running'
    flow.db.close()
    print('Owner responsibility, exact proposal, untouched frozen scope, replay/restart, optional policy file and revocation passed.')
if __name__=='__main__':
    with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ,{'ASCIN_CODEX_BIN':'/bin/false'}):
        root=Path(tmp);exercise(root);continuation_regression(root/'continuation')
