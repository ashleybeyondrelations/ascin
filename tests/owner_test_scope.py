"""Owner-scoped effective test requirements on a retained frozen batch, via real Core HTTP."""
import copy, hashlib, json, sqlite3, sys, tempfile
from contextlib import ExitStack
from pathlib import Path
from urllib.request import Request,urlopen
from urllib.error import HTTPError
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
    with tempfile.TemporaryDirectory() as tmp:exercise(Path(tmp))
