"""Real Core attestation consumed by persisted configured Flow stages, without deployment."""
from contextlib import ExitStack, contextmanager
import copy
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'flow'), str(ROOT/'tests')]
from ascin_flow import Flow, open_store, encode, digest
from git_pin import hub

SPEC = {'steps': {
    'Tester': {'role':'tester.flow.v1'},
    'Consumer': {'role':'consumer.flow.v1','worker':'consumer','instruction':'Use the settled test fact.',
                 'case_facts':[{'stage':'Tester','schema':'settled-report.v1','outcome':'passed'}]}}}
REPORT = {'outcome':'passed','detail':'Individual test passed. Batch-only criterion remains due.','evidence':[]}
PRIOR = {'id':'tester','stage':'Tester','report_id':'test-report','report':REPORT,'exports':[],
         'batch_acceptance':{'plan':{'assertions':[{'id':'combined','stage':'batch-test-acceptance'}]}}}


class PausedCore:
    """Stop fixture workers around direct seed edits; production calls use real HTTP."""
    def __init__(self, folder):
        self.folder=folder
        self.stack=ExitStack()
    def __enter__(self):
        self.api=self.stack.enter_context(hub(ROOT,self.folder))
        return self
    def __exit__(self,*args): return self.stack.__exit__(*args)
    def __call__(self,path,body=None): return self.api(path,body)
    @contextmanager
    def edit(self):
        self.stack.close()
        with sqlite3.connect(self.folder/'coordination.sqlite') as db:
            yield db
        self.api=self.stack.enter_context(hub(ROOT,self.folder))


class Transport:
    def __init__(self, api):
        self.api=api
        self.requests={}
        self.lost=True
        self.fact_calls=0
    def call(self, method, path, body=None):
        if path.endswith('/case-fact'):
            self.fact_calls+=1
            return self.api(path, body)
        if method=='GET':
            return {'awaiting_owner':False,'continuation':None}
        ident=path.rsplit('/',1)[-1]
        if ident not in self.requests:
            self.requests[ident]=copy.deepcopy(body)
        else:
            assert self.requests[ident]==body, 'restart changed the admitted assignment'
        if self.lost:
            self.lost=False
            raise ConnectionError('lost dispatch reply')
        return {'id':ident,'state':'succeeded','report_id':ident+'-report',
                'report':{'outcome':'passed','detail':'done'},'exports':[],
                'case_handoff':{'case':'case','section':'reviewed/handoff-'+ident,'revision':1}}


class Facts(unittest.TestCase):
    def test_real_core_fact_controls_normal_stage_and_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            with PausedCore(folder/'core') as api:
                # Seed already-settled receipts in the real Core's isolated database.
                with api.edit() as core:
                    for ident,job,tool,result,caller in [('case','origin','flow.start.v1',{},'owner'),
                        ('tester','work','agent.provision.v1',{},'participant:flow-route'),
                        ('test-report','work','case.report.v1',REPORT,'assignment:tester')]:
                        core.execute("INSERT INTO calls(id,job,tool,state,input,result,caller) VALUES(?,?,?,'succeeded','{}',?,?)",
                                     (ident,job,tool,encode(result),caller))
                    core.execute("INSERT INTO assignments(invocation,settings) VALUES('tester',?)",(encode({'id':'tester.flow.v1'}),))
                    core.execute("INSERT INTO occurrences VALUES('tester','case',NULL,?,'flow-route','tester-worker',?,'test-report')",
                                 (digest(SPEC),encode({'role':'tester.flow.v1'})))
                    core.execute("INSERT INTO job_source_commits VALUES('work','source','pinned-source')")
                    core.execute("INSERT INTO logical_cases VALUES('case','{}','{}')")
                    core.execute("INSERT INTO case_record_revisions VALUES('case','reviewed/handoff-tester',1,?,'flow',NULL,'','admission')",
                                 (encode({'manifest':{'section':'reviewed/manifest','revision':3}}),))
                transport=Transport(api)
                flow_path=folder/'flow.sqlite'
                db=open_store(flow_path)
                db.execute("INSERT INTO issues VALUES('case','origin','brief',?,?,'Consumer',1,'running','', 'tester',0)",
                           (encode(SPEC),digest(SPEC)))
                db.execute("INSERT INTO steps VALUES('case',0,'Tester','{}',?)",(encode(PRIOR),))
                db.commit()
                flow=Flow(db,transport,None,SPEC,None)
                issue=lambda:db.execute("SELECT * FROM issues WHERE id='case'").fetchone()
                with self.assertRaises(ConnectionError): flow.advance(issue())
                pinned=json.loads(db.execute('SELECT pins FROM case_fact_inputs').fetchone()[0])
                self.assertEqual(pinned[0]['receipt'],'test-report')
                self.assertEqual(pinned[0]['source_pin'],{'source':'pinned-source'})
                self.assertEqual(pinned[0]['manifest_input']['manifest']['revision'],3)
                with api.edit() as core:
                    core.execute("INSERT INTO case_record_revisions VALUES('case','draft/tester.flow.v1/notes',1,?,'tester','tester','','test-report')",
                                 (encode({'text':'pretend accepted, newer manifest 99'}),))
                    core.execute("INSERT INTO case_record_revisions VALUES('case','reviewed/manifest',99,'{}','machine',NULL,'','new')")
                db.close()
                db=open_store(flow_path)
                flow=Flow(db,transport,None,SPEC,None)
                flow.advance(issue())
                flow.tick()
                self.assertEqual(len(transport.requests),1)
                self.assertEqual(transport.fact_calls,1)
                self.assertEqual(issue()['state'],'accepted')
                settled=json.loads(db.execute("SELECT result FROM steps WHERE position=1").fetchone()[0])
                self.assertEqual(settled['case_fact_inputs'],pinned)
                prior=json.loads(db.execute("SELECT result FROM steps WHERE position=0").fetchone()[0])
                self.assertEqual(prior['batch_acceptance'],PRIOR['batch_acceptance'])
                self.assertNotIn('member_results',settled)
                db.close()
                req={'case':'case','definition':digest(SPEC),'writer':'tester.flow.v1','receipt':'test-report','schema':'settled-report.v1'}
                for change in ({'writer':'forged'},{'receipt':'stale'},{'schema':'draft/notes'},{'case':'other'}):
                    with self.assertRaises(HTTPError):api('/occurrences/tester/case-fact',{**req,**change})

    def test_draft_schema_cannot_dispatch(self):
        spec=copy.deepcopy(SPEC)
        spec['steps']['Consumer']['case_facts'][0]['schema']='draft/notes'
        db=open_store(':memory:')
        db.execute("INSERT INTO issues VALUES('case','origin','brief',?,?,'Consumer',1,'running','','tester',0)",(encode(spec),digest(spec)))
        db.execute("INSERT INTO steps VALUES('case',0,'Tester','{}',?)",(encode(PRIOR),))
        transport=Transport(None)
        flow=Flow(db,transport,None,spec,None)
        flow.advance(db.execute('SELECT * FROM issues').fetchone())
        row=db.execute('SELECT * FROM issues').fetchone()
        self.assertEqual(row['state'],'blocked')
        self.assertIn('unsupported case fact schema',row['detail'])
        self.assertFalse(transport.requests)
        db.close()

    def test_approved_scope_change_requires_fresh_fact_before_dispatch(self):
        db=open_store(':memory:')
        db.execute("INSERT INTO issues VALUES('case','origin','brief',?,?,'Consumer',2,'running','','gate',0)",(encode(SPEC),digest(SPEC)))
        db.execute("INSERT INTO steps VALUES('case',0,'Tester','{}',?)",(encode(PRIOR),))
        gate={'id':'gate','stage':'Mediator','report':{'outcome':'passed','detail':'approved changed criteria'},
              'scope_change_decision':{'choice':'approve'}}
        db.execute("INSERT INTO steps VALUES('case',1,'Mediator','{}',?)",(encode(gate),))
        transport=Transport(None)
        flow=Flow(db,transport,None,SPEC,None)
        flow.advance(db.execute('SELECT * FROM issues').fetchone())
        self.assertEqual(db.execute('SELECT state FROM issues').fetchone()[0],'blocked')
        self.assertFalse(transport.requests)
        self.assertEqual(transport.fact_calls,0)
        db.close()

if __name__=='__main__': unittest.main(argv=[sys.argv[0]],verbosity=2)
