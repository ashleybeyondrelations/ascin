"""Discard and cancellation use real APIs; preaccepted rows are lifecycle setup only."""
import json
from pathlib import Path
import secrets
import sqlite3
import sys
import tempfile
from urllib.error import HTTPError

sys.path.insert(0,str(Path(__file__).resolve().parent))
from utility_enrollment_integration import utility_fixture
from git_pin import hub
from ascin_flow import Client


def exercise(root):
    token=secrets.token_hex(32)
    replays=[]
    with utility_fixture(root,operator_token=token) as f:
        def accepted(issue):
            origin=issue+'-intake'
            f.manager.call('PUT','/jobs/'+origin,{'receiver':'flow','job_type':'ascin.monitor.v1'})
            with sqlite3.connect(f.state/'coordination.sqlite') as db,db:
                for ident,tool,result in [(issue,'flow.start.v1',{}),
                        (issue+'-accepted','agent.provision.v1',{}),
                        (issue+'-report','case.report.v1',{'outcome':'passed','evidence':[]})]:
                    db.execute("INSERT INTO calls(id,tool,state,job,input,result) VALUES(?,?,'succeeded',?,'{}',?)",
                               (ident,tool,origin,json.dumps(result)))
                db.execute("INSERT INTO occurrences VALUES(?,?,NULL,?,'flow-route','flow-acceptor','{}',?)",
                           (issue+'-accepted',issue,'a'*64,issue+'-report'))
                db.execute('INSERT INTO production_eligibility VALUES(?,?)',
                    (issue,json.dumps({'issue':issue,'disposable_occurrence':issue+'-accepted',
                                     'disposable_acceptance':issue+'-report'})))
            return origin

        for issue,action in [('to-relocate','Batcher'),('to-discard','Discard')]:
            origin=accepted(issue)
            placed=f.flow.call('PUT','/batch-placements/'+issue,{'new_batch':True})
            path='/batch-jobs/'+placed['batch']+'/revise'
            request={'expected_revision':placed['revision'],'supersedes':None,
                'defer':[{'issue':issue,'reason':'Owner discards saved source.','next_owner':action}]}
            if action=='Discard':
                try:f.tester.call('PUT',path,request)
                except HTTPError as error:assert error.code==403,error.read()
                else:raise AssertionError('worker discarded owner work')
            cleared=f.manager.call('PUT',path,request)
            if action=='Batcher':
                moved=f.flow.call('PUT','/batch-followup-queue')
                target=moved['placement']['batch']
                assert f.manager.call('GET','/batch-jobs/'+target)['issues']==[issue]
                assert not f.manager.call('GET','/jobs/'+origin+'/cancel')['cancelled']
                f.manager.call('PUT','/jobs/'+origin+'/cancel',{})
                after=f.manager.call('GET','/batch-jobs/'+target)
                assert after['issues']==[],after
                f.manager.call('PUT','/jobs/'+origin+'/cancel',{})
                assert f.manager.call('GET','/batch-jobs/'+target)['revision']==after['revision']
            else:
                assert f.manager.call('PUT',path,request)==cleared
                assert f.manager.call('GET','/jobs/'+origin+'/cancel')['cancelled']
                replays.append((path,request,cleared))
            assert f.flow.call('PUT','/batch-followup-queue') is None
            try:f.flow.call('PUT','/batch-placements/'+issue,{'new_batch':True})
            except HTTPError as error:assert error.code==403,error.read()
            else:raise AssertionError('canceled member relocated again')

    # Persisted cancellation fences, dispositions and replay identities survive
    # an actual Core restart; no fixture rewrites the outcome on restart.
    with hub(root/'repo',root/'state',operator_token=token) as api:
        flow=Client(api.url,(root/'registered-identities/flow-route').read_text().strip())
        assert flow.call('PUT','/batch-followup-queue') is None
        for path,request,cleared in replays:
            assert api(path,request)==cleared
        for issue in ('to-relocate','to-discard'):
            assert api('/jobs/'+issue+'-intake/cancel')['cancelled']
            try:flow.call('PUT','/batch-placements/'+issue,{'new_batch':True})
            except HTTPError as error:assert error.code==403,error.read()
            else:raise AssertionError('restart reopened discarded member')
    print('Real API discard, deliberate deferral, relocation cleanup, authorization, exact replay and Core restart passed.')


if __name__=='__main__':
    with tempfile.TemporaryDirectory(prefix='ascin-discard-check-') as tmp:
        exercise(Path(tmp))
