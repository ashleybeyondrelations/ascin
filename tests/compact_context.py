"""Exercise production enrollment and dispatch paths without provider or host writes."""
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

PROJECT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(PROJECT/'flow'), str(PROJECT/'tests')]
from ascin_flow import Flow, batch_definitions, digest, encode, open_store, compact_handoff
from enroll import enroll
from role_context import BATCH_IMPLEMENTER_BRIEF
from production_batch_flow import IsolatedBatchCore

class Admin:
    def __init__(self):
        self.roles = {}
    def call(self, method, path, body=None):
        if path == '/connectors':
            return [{'revision':1,'serving':None}]
        if body and body.get('tool') == 'registry.register.v1':
            item = body['input']
            if item['kind'] == 'scoped-role':
                previous = self.roles.setdefault(item['id'], item['definition'])
                if previous != item['definition']:
                    raise AssertionError('mutated immutable registration')
            return {'state':'succeeded'}
        return {'state':'succeeded'}

class CompactContext(unittest.TestCase):
    def test_registered_shared_context_covers_planning_then_repair(self):
        admin = Admin()
        route = json.loads((PROJECT/'flow/native-maintenance.json').read_text())
        route['steps'] = {}
        route['batch_placement'] = True
        with tempfile.TemporaryDirectory() as folder, patch('enroll.Client', return_value=admin):
            enroll('http://fixture.invalid', Path(folder), route, admin=admin)
            enroll('http://fixture.invalid', Path(folder), route, admin=admin)
        for definition in batch_definitions():
            for step in ('implementer','migrator','review','test_deployer','accept_combined','installer'):
                if step in definition:
                    self.assertIn(definition[step]['role'], admin.roles)
        base = admin.roles['batch-implementer.flow.v2']
        revised = admin.roles[BATCH_IMPLEMENTER_BRIEF]
        self.assertEqual({k:v for k,v in base.items() if k not in ('purpose','handoff')},
                         {k:v for k,v in revised.items() if k not in ('purpose','handoff')})
        self.assertIn('artifact.put.v1', revised['actions'])
        self.assertIn('During repair', revised['purpose'])
        self.assertIn('not a completed candidate', revised['purpose'])
        self.assertIn('Do not repeat production generation', revised['purpose'])
        for step in ('implementer','repair','plan_checks'):
            definition = batch_definitions()[2]
            core = IsolatedBatchCore()
            core.batch = {'id':'batch','stage':'decision','request':{'definition':digest(definition),
                'revision':16,'workflow_version':3},'proof':{},'members':[],
                'decision':{'step':step,'occurrence':'occ-'+step,'prior':{'id':'checkpoint','result':{'kind':'conflict'}},'evidence':{}}}
            db = open_store(':memory:')
            try:
                flow = Flow(db,core,core,route,None)
                flow.delivery = core
                flow.advance_production()
                assignment = core.acceptances['occ-'+step]
                self.assertEqual(assignment['brief_revision'], BATCH_IMPLEMENTER_BRIEF)
                context = json.loads(assignment['instructions'])
                self.assertEqual(set(context), {'job', 'task', 'context'})
                self.assertEqual(context['job'], 'work-occ-'+step)
                self.assertEqual(context['context'], {'section':'reviewed/assignment-occ-'+step+'/catalog','revision':1})
                self.assertEqual(assignment['individual_context']['stage'],step)
                self.assertEqual(assignment['individual_context']['required_references'],['checkpoint'])
            finally:
                db.close()

    def test_medium_handoff_uses_readable_legacy_overflow(self):
        context = {'issue':'case','stage':'Reviewer','instruction':'Review the pinned patch.',
                   'request':'Original brief. '*500,'history':{},'evidence':[]}
        original = copy.deepcopy(context)
        overflow = compact_handoff(context,[],{},occurrence='review')
        self.assertEqual(overflow,original)
        self.assertEqual(context['handoff_overflow'],'review')
        self.assertLessEqual(len(encode(context).encode()),4096)
        print('4c medium handoff bytes:',len(encode(original).encode()),'->',len(encode(context).encode()))

if __name__ == '__main__':
    unittest.main(verbosity=2)
