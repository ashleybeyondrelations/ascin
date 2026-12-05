"""Exact owner approvals select corrected tests across restart and receiver custody."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'flow'))
import regression_selection as selection
from ascin_flow import Flow


def ref(name):
    return {'invocation':name, 'sha256':hashlib.sha256(name.encode()).hexdigest(), 'size':10}


def tester(name):
    artifact = ref(name)
    return {'id':'tester-'+name, 'report_id':'report-'+name, 'stage':'Tester', 'role':'tester.flow.v1',
            'issue':'case', 'definition':'pin', 'state':'succeeded', 'report':{'outcome':'mediate'},
            'exports':[{'id':name, 'tool':'artifact.put.v1', 'result':artifact},
                       {'id':'check-'+name, 'tool':'case.check.v1',
                        'result':{'base':'a'*40, 'passed':False, 'regression':artifact, 'patch':None}}]}


def fixture():
    first = tester('first')
    original = selection.installed.baseline(first)
    first['installed_baseline'] = original
    second = tester('second')
    plan = {'action':'scope_change', 'regression_replacement':{'previous':ref('first'),
            'regression':ref('second'), 'baseline':'check-second', 'reason':'Correct the invalid assertion.'}}
    detail = json.dumps(plan)
    binding = {'issue':'case', 'definition':'pin', 'gate':'owner', 'report':'report-owner',
               'proposal_sha256':hashlib.sha256(detail.encode()).hexdigest()}
    decision = {**binding, 'choice':'approve'}
    owner = {'id':'owner', 'report_id':'report-owner', 'issue':'case', 'definition':'pin',
             'role':'mediator.flow.v1', 'state':'succeeded', 'exports':[],
             'report':{'outcome':'passed', 'detail':detail}, 'continuation':json.dumps(decision),
             'mediation_route':plan, 'scope_change_gate':{'binding':binding,'proposal':plan},
             'scope_change_decision':decision}
    return [first, second, owner]


class Replacement(unittest.TestCase):
    def test_approved_chain_survives_restart_and_receiver_verifies_custody(self):
        history = fixture()
        active = selection.selected(json.loads(json.dumps(history)))
        self.assertEqual(active['regression'], ref('second'))
        self.assertEqual(active['historical']['regression'], ref('first'))
        occurrences = {h['id']:h for h in history}
        self.assertEqual(selection.verify_selection(active, occurrences.__getitem__,
                         lambda _:history[1], 'case','pin'), active)
        occurrences['owner']['continuation'] = 'approve'
        with self.assertRaises(ValueError):
            selection.verify_selection(active, occurrences.__getitem__, lambda _:history[1], 'case','pin')

    def test_stale_or_cross_assignment_baseline_is_rejected(self):
        history = fixture()
        replacement = history[-1]['mediation_route']['regression_replacement']
        for field, value in [('previous',ref('stale')), ('baseline','other-check')]:
            bad = {**replacement,field:value}
            with self.assertRaises(ValueError):
                selection.validate(bad, selection.candidates(history[:2]), history[0]['installed_baseline'])
        history[1]['exports'].pop(0)
        self.assertEqual(selection.candidates(history[:2]), [{'regression':ref('first'),'baseline':'check-first'}])

    def test_forged_approval_and_cross_case_receiver_are_rejected(self):
        history = fixture()
        active = selection.selected(history)
        occurrences = {h['id']:h for h in history}
        history[1]['issue'] = 'other-case'
        with self.assertRaises(ValueError):
            selection.verify_selection(active, occurrences.__getitem__, lambda _:history[1], 'case','pin')
        history[-1]['scope_change_decision']['report'] = 'stale'
        with self.assertRaises(ValueError):
            selection.selected(history)

    def test_chained_replacements_and_replay_are_exact(self):
        history = fixture()
        third = tester('third')
        owner = deepcopy(history[-1])
        owner.update(id='owner2', report_id='report-owner2')
        plan = deepcopy(owner['mediation_route'])
        plan['regression_replacement'].update(previous=ref('second'),regression=ref('third'),baseline='check-third')
        binding = {**owner['scope_change_gate']['binding'],'gate':'owner2','report':'report-owner2'}
        owner.update(mediation_route=plan,scope_change_gate={'binding':binding,'proposal':plan},
                     scope_change_decision={**binding,'choice':'approve'})
        history += [third,owner]
        self.assertEqual(selection.selected(history)['regression'],ref('third'))
        with self.assertRaises(ValueError):
            selection.selected(history + [owner])

    def test_corrected_regression_and_retained_patch_reach_individual_acceptance(self):
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        # The production module has the same name; load the fixture by its file explicitly.
        import importlib.util
        spec = importlib.util.spec_from_file_location('installed_acceptance_fixture', Path(__file__).with_name('installed_checks.py'))
        fixture_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fixture_module)
        from unittest.mock import patch as mock_patch
        fixture = fixture_module.InstalledChecks('runTest')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        original = fixture.occurrence
        counts = {}
        historical = None
        proposed = None
        retained_patch = None
        owner_id = None

        def route(ident, body):
            nonlocal historical, proposed, retained_patch, owner_id
            context = json.loads(body['instructions'])
            stage = context['stage']
            counts[stage] = counts.get(stage, 0) + 1
            count = counts[stage]
            if (stage=='Tester' and count==2) or (stage=='Coder' and count==2):
                result = original(ident, {**body,'instructions':json.dumps({**context,'stage':'Scoper'})})
            else:
                result = original(ident, body)
            if stage=='Tester' and count==1:
                historical = fixture.regression
            elif stage=='Tester' and count==2:
                proposed = fixture.put_artifact('work-'+ident,'corrected-regression','corrected assertion')
                failure = {'passed':False,'base':fixture_module.BASE,'patch':None,'regression':proposed}
                result['exports'] = [fixture_module.entry('corrected-regression','artifact.put.v1',proposed),
                    fixture.save('work-'+ident,'corrected-baseline','case.check.v1',failure)]
            elif stage=='Coder' and count==1:
                retained_patch = fixture.candidate_patch
            elif stage=='Coder' and count==2:
                if 'evidence_lookup' in context:
                    admitted = body['test_evidence']
                    self.assertEqual(admitted['baseline'], 'corrected-baseline')
                    self.assertEqual(admitted['patch'], retained_patch['invocation'])
                    self.assertIn('report-' + owner_id, admitted['approval_chain'])
                    self.assertEqual(fixture.receipts['corrected-baseline']['result']['regression'], proposed)
                    self.assertEqual(fixture.receipts['baseline-failure']['result']['regression'], historical)
                    self.assertNotIn('installed_baseline', context)
                else:
                    self.assertEqual(context['installed_baseline']['regression'], proposed)
                    self.assertEqual(context['installed_baseline']['historical']['regression'], historical)
                    self.assertEqual(context['retained_candidate_patch'],retained_patch)
                fixture.regression = proposed
                fixture.checked = {**fixture.checked,'regression':proposed}
                result['exports'] = [fixture.save('work-'+ident,'read-retained','artifact.read.v1',
                    {'reference':retained_patch,'content':fixture.contents[retained_patch['invocation']]}),
                    fixture.save('work-'+ident,'corrected-coder-check','case.check.v1',fixture.checked)]
            elif stage=='Reviewer':
                contract = body['review_approval']
                expected = historical if count in (1,2) else proposed
                self.assertEqual(contract['fields']['check']['passing_check']['regression'], expected)
                self.assertEqual(contract['fields']['patch']['equals'], retained_patch)
                if count in (1,2):
                    result['report'].update(outcome='mediate', detail='Correct the invalid regression assertion.' if count==1 else 'Seek exact owner approval for corrected test.')
                else:
                    self.assertIn('corrected-baseline', contract['receipts'])
                    self.assertIn('report-' + owner_id, contract['receipts'])
            elif stage=='Mediator' and count==1:
                result['report']['detail'] = json.dumps({'next_stage':'Tester','return_stage':'Reviewer',
                    'reason':'Correct the invalid assertion.','work':'Author the corrected failing regression.',
                    'evidence':['review-check']})
            elif stage=='Mediator' and count==2:
                owner_id = ident
                result['report']['detail'] = json.dumps({'action':'scope_change','next_stage':'Coder','return_stage':None,
                    'reason':'Use the corrected assertion on the retained patch.','work':'Rerun the retained patch with the approved corrected regression.',
                    'evidence':['corrected-baseline'], 'regression_replacement':{'previous':historical,
                    'regression':proposed,'baseline':'corrected-baseline','reason':'The original assertion tested invalid behavior.'}})
            return result

        with mock_patch.object(fixture,'occurrence',side_effect=route):
            for _ in range(20):
                fixture.flow.advance(fixture.current())
                if fixture.current()['state']=='waiting':
                    result=json.loads(fixture.db.execute('SELECT result FROM steps WHERE issue=? AND position=?',
                                      (fixture.issue,fixture.current()['position'])).fetchone()[0])
                    gate=result['scope_change_gate']
                    fixture.occurrences[owner_id]['continuation']=json.dumps({**gate['binding'],'choice':'approve'})
                if fixture.current()['stage']=='Acceptor':
                    break
            self.assertEqual(fixture.current()['stage'],'Acceptor',fixture.current()['detail'])
            # Keep the fixture's WAL within the regression worker's file limit.
            fixture.db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            fixture.flow.advance(fixture.current())
        self.assertEqual(fixture.current()['state'],'eligible',fixture.current()['detail'])
        self.assertEqual(fixture.candidate_patch,retained_patch)
        history=[json.loads(row[0]) for row in fixture.db.execute('SELECT result FROM steps WHERE issue=? ORDER BY position',(fixture.issue,))]
        review=next(item['installed_review'] for item in reversed(history) if item.get('installed_review'))
        self.assertEqual(counts['Reviewer'], 3)
        self.assertEqual(review['candidate']['regression'], proposed)
        self.assertEqual(review['checks']['original']['historical']['regression'],historical)
        self.assertEqual(fixture.installs,1)

    def test_coder_repair_and_reviewer_use_active_exact_regression(self):
        history = fixture()
        patch = ref('patch')
        active = selection.selected(history)
        check = {'passed':True,'base':'a'*40,'commit':'b'*40,'tree':'c'*40,
                 'patch':patch,'regression':ref('second')}
        for stage in ('Coder','Repair'):
            result = {'report':{'outcome':'passed'},'exports':[
                {'id':'patch','tool':'artifact.put.v1','result':patch},
                {'id':'passing','tool':'case.check.v1','result':check}]}
            Flow.settle_installed_stage(stage, history, result)
            self.assertEqual(result['installed_patch'],patch)
            result['exports'][1]['result'] = {**check,'regression':ref('first')}
            with self.assertRaises(selection.installed.HandoffError):
                Flow.settle_installed_stage(stage, history, result)
        recipe = ref('recipe')
        history[0]['installed_tester'] = {'original':history[0]['installed_baseline'],'recipe':recipe}
        history[0]['exports'].append({'id':'recipe','tool':'artifact.put.v1','result':recipe})
        history.append({'installed_patch':patch})
        reviewer = {'id':'reviewer','report_id':'reviewer-report','report':{'detail':json.dumps({
                    'recipe_sha256':recipe['sha256'],'patch':patch,'check':'passing','reason':'Scope retained.'})},
                    'exports':[{'id':'passing','tool':'case.check.v1','result':check}]}
        Flow.settle_installed_stage('Reviewer', history, reviewer)
        self.assertEqual(reviewer['installed_review']['checks']['original'],active)
        self.assertEqual(reviewer['installed_review']['candidate']['regression'],ref('second'))

    def test_cancelled_waiting_owner_gate_projects_terminal_without_dispatch(self):
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from validated_scope_routing import Routing, OWNER_PROPOSAL
        fixture = Routing('runTest')
        fixture.setUp()
        try:
            status = fixture.advance(OWNER_PROPOSAL)
            gate = status['scope_change_gate']
            count = len(fixture.core.requests)
            fixture.core.receipts[gate['binding']['gate']]['case_cancelled'] = True
            fixture.restart()
            fixture.advance()
            self.assertEqual(fixture.issue()['state'], 'cancelled')
            self.assertEqual(len(fixture.core.requests), count)
        finally:
            fixture.doCleanups()

    def test_retained_patch_requires_current_authorized_read(self):
        patch = ref('patch')
        history = [{'installed_patch':patch}]
        self.assertEqual(selection.retained_patches(history, {'exports':[]}), [])
        self.assertEqual(selection.retained_patches(history, {'exports':[
            {'tool':'artifact.read.v1','result':{'reference':patch}}]}), [patch])


if __name__=='__main__':
    unittest.main(verbosity=2)
