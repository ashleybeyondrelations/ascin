"""Ordered routes, isolated durable Flow/Core fixture. No installed or live actions."""
import copy
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parent))
from validated_scope_routing import Routing, Core, PROPOSAL, ISSUE, DEFINITION
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
import route_overrides as routes
from ascin_flow import digest, encode

PLAN = {'revision':0, 'steps':[
    {'stage':'Tester','work':'Inspect the baseline.','reason':'Resolve recipe evidence.','evidence':['prior-check']},
    {'stage':'Coder','work':'Inspect the saved candidate.','reason':'Check retained coverage.','evidence':['prior-review-report']}],
    'resume_stage':'Reviewer'}

class OrderedCore(Core):
    def __init__(self):
        super().__init__()
        self.action = PLAN
        self.lose_reply = False
        self.running = False
        self.next_outcome = 'passed'
    def call(self, method, path, body=None):
        ident = path.split('/')[-1]
        fresh = method=='PUT' and ident not in self.requests
        reply = super().call(method, path, body)
        if fresh:
            reply['report']['detail'] = 'Completed the assigned work.'
            reply['report']['outcome'] = self.next_outcome
            self.next_outcome = 'passed'
            if self.action is not None:
                reply['exports'].append({'id':ident+'-route','tool':routes.TOOL,
                    'result':{'assignment':ident,'issue':ISSUE,'definition':body['definition'],
                              'proposal':copy.deepcopy(self.action)}})
                self.action = None
            self.receipts[ident] = copy.deepcopy(reply)
            if self.lose_reply:
                self.lose_reply = False
                raise ConnectionError('reply lost after durable admission')
        if self.running:
            return {**reply,'state':'running','report':None}
        return copy.deepcopy(self.receipts[ident])

class Ordered(Routing):
    # Inherit the fixture, not the legacy tests (run separately below).
    def setUp(self):
        super().setUp()
        self.core = OrderedCore()
        self.flow.core = self.core
        spec = copy.deepcopy(DEFINITION)
        spec['route_overrides'] = True
        self.db.execute('UPDATE issues SET definition=?,digest=?', (encode(spec),digest(spec)))
        self.db.commit()

    def test_two_steps_resume_and_lane_reuse(self):
        self.advance()
        self.assertEqual(self.issue()['stage'],'Tester')
        self.advance()
        self.assertEqual(self.issue()['stage'],'Coder')
        self.advance()
        self.assertEqual(self.issue()['stage'],'Reviewer')
        state = routes.read(self.db, ISSUE)
        self.assertIsNone(state['active'])
        self.assertEqual([s['state'] for s in state['history'][-1]['proposal']['steps']],['settled','settled'])
        self.assertEqual(len(self.core.requests),3)
        self.advance()
        # Reviewer uses its own pinned success, not the old override.
        self.assertEqual(self.issue()['stage'],DEFINITION['steps']['Reviewer']['passed'])
        self.assertEqual(len(self.core.requests),4)

    def test_lost_reply_restart_and_admit_once(self):
        self.advance()
        self.core.lose_reply = True
        with self.assertRaises(ConnectionError):
            self.advance()
        state = routes.read(self.db, ISSUE)
        self.assertEqual(state['active']['steps'][0]['state'],'pending')
        self.restart()
        self.advance()
        self.assertEqual(self.issue()['stage'],'Coder')
        self.assertEqual(len(self.core.requests),2)
        self.advance()
        self.assertEqual(len(self.core.requests),3)
        self.assertIsNone(routes.read(self.db, ISSUE)['active'])

    def test_amend_pending_preserves_admitted_and_revision(self):
        self.advance()
        self.core.action = {**copy.deepcopy(PLAN),'revision':1,'steps':[copy.deepcopy(PLAN['steps'][1])]}
        self.advance()
        state = routes.read(self.db, ISSUE)
        self.assertEqual(state['revision'],2)
        self.assertEqual([s['entry']['stage'] for s in state['active']['steps']],['Tester','Coder'])
        self.assertEqual(state['active']['steps'][0]['state'],'settled')
        self.assertEqual(state['history'][0]['resolution'],'superseded_pending')
        self.advance()
        self.assertEqual(self.issue()['stage'],'Reviewer')

    def test_stale_revision_rejected_without_new_assignment(self):
        self.advance()
        self.core.action = copy.deepcopy(PLAN)
        status = self.advance()
        self.assertIn('revision:',status['detail'])
        self.assertEqual(self.issue()['stage'],'Mediator')
        self.assertEqual(len(self.core.requests),2)
        self.assertEqual(routes.read(self.db, ISSUE)['revision'],1)

    def test_cancellation_retains_history_rejects_replay(self):
        self.advance()
        with self.db:
            routes.clear(self.db, ISSUE,'cancelled')
        old = copy.deepcopy(PLAN)
        row = self.issue()
        result = {'id':'old-assignment','exports':[{'id':'action','tool':routes.TOOL,'result':{
            'assignment':'old-assignment','issue':ISSUE,'definition':row['digest'],'proposal':old}}]}
        contract = {'revision':0}
        with self.assertRaisesRegex(ValueError,'revision:'):
            routes.proposal(self.db,row,result,contract)
        state = routes.read(self.db,ISSUE)
        self.assertIsNone(state['active'])
        self.assertEqual(state['history'][-1]['resolution'],'cancelled')
        self.assertEqual(len(self.core.requests),1)

    def test_routine_without_action_keeps_empty_override(self):
        self.core.action = None
        self.advance()
        self.assertIsNone(routes.read(self.db,ISSUE)['active'])
        self.assertEqual(routes.read(self.db,ISSUE)['revision'],0)

    def test_owner_scope_approval_restart_and_cancellation(self):
        self.core.action={**copy.deepcopy(PLAN),'revised_criteria':['Confirm café λ.'],
                          'outstanding_checks':['Keep installed checks due.']}
        waiting=self.advance()
        gate=waiting['scope_change_gate']
        self.assertEqual(self.issue()['state'],'waiting')
        self.assertIsNone(routes.read(self.db,ISSUE)['active'])
        self.assertEqual(gate['binding']['proposal_sha256'],digest(self.core.receipts[gate['binding']['gate']]['exports'][-1]['result']['proposal']))
        self.answer(gate,'approve')
        self.restart()
        self.advance()
        state=routes.read(self.db,ISSUE)
        self.assertEqual(state['active']['approved_scope']['revised_criteria'],['Confirm café λ.'])
        self.advance()
        self.advance()
        self.assertEqual(self.issue()['stage'],'Reviewer')
        self.assertEqual(len(self.core.requests),3)

    def test_null_resume_follows_last_roles_pinned_route(self):
        self.core.action={**copy.deepcopy(PLAN),'steps':[copy.deepcopy(PLAN['steps'][1])],'resume_stage':None}
        self.advance()
        self.assertEqual(self.issue()['stage'],'Coder')
        self.advance()
        self.assertEqual(self.issue()['stage'],'Reviewer')
        self.assertIsNone(routes.read(self.db,ISSUE)['active'])

    def test_failed_step_keeps_pending_during_recovery(self):
        self.advance()
        self.core.next_outcome = 'failed'
        self.advance()
        state=routes.read(self.db,ISSUE)
        self.assertTrue(state['active']['suspended'])
        self.assertEqual(state['active']['steps'][1]['state'],'pending')
        self.assertIsNone(routes.pending(self.db,self.issue()))

# Do not run inherited legacy report-prose tests against the opted-in definition.
for name in list(vars(Routing)):
    if name.startswith('test_'):
        setattr(Ordered,name,None)

if __name__=='__main__':
    suite=unittest.TestLoader().loadTestsFromTestCase(Ordered)
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
