"""Case-owned ordered routes; Coordination remains the admission authority."""
import json
import regression_selection as regression

TOOL = 'case.route.v1'

def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)

def install(db):
    db.executescript('''CREATE TABLE IF NOT EXISTS route_overrides(
        issue TEXT PRIMARY KEY, revision INTEGER NOT NULL, active TEXT, history TEXT NOT NULL);
    ''')

def read(db, issue):
    row = db.execute('SELECT revision,active,history FROM route_overrides WHERE issue=?', (issue,)).fetchone()
    return {'revision':row[0], 'active':json.loads(row[1]) if row[1] else None,
            'history':json.loads(row[2])} if row else {'revision':0, 'active':None, 'history':[]}

def save(db, issue, state):
    db.execute('INSERT INTO route_overrides VALUES(?,?,?,?) ON CONFLICT(issue) DO UPDATE SET '
               'revision=excluded.revision,active=excluded.active,history=excluded.history',
               (issue,state['revision'],encoded(state['active']) if state['active'] else None,encoded(state['history'])))

def contract(db, issue, spec, history, destinations, scope):
    state = read(db, issue['id'])
    active = state['active']
    # A delegated worker can amend only the remaining entries of its own list.
    admitted = active and next((s for s in active['steps'] if s['state']!='settled'), None)
    authorized = issue['stage']==spec.get('mediate') or (admitted and (admitted.get('position')==issue['position'] or
                      admitted['state']=='pending' and admitted['entry']['stage']==issue['stage']))
    if not authorized:
        return None
    if active:
        destinations = active['allowed_destinations']
    if not destinations:
        return None
    resume = sorted({target for targets in destinations.values() for target in targets if target})
    return {'schema':'ascin.route-override.v1', 'tool':TOOL, 'revision':state['revision'],
            'case_state':{key:issue[key] for key in ('id','digest','stage','position','parent')},
            'allowed_stages':list(destinations), 'allowed_resume':resume,
            'allowed_destinations':destinations, 'approved_scope':scope, 'active_regression':regression.selected(history),
            'regression_replacement_candidates':regression.candidates(history), 'mediator_stage':spec.get('mediate'),
            'receipts':sorted({r['id'] for h in history for r in h.get('exports', [])} |
                              {h['report_id'] for h in history if h.get('report_id')}),
            'pending':[] if not active else [
                s['entry'] for s in active['steps'] if s['state']=='pending'
                and not (s is admitted and issue['stage'] != spec.get('mediate'))],
            'example':{'revision':state['revision'], 'steps':[{'stage':next(iter(destinations), ''),
                        'work':'Inspect the saved receipt.', 'reason':'Resolve the recorded prerequisite.',
                        'evidence':[] }], 'resume_stage':resume[0] if resume else None}}

def proposal(db, issue, result, contract):
    exports = [e for e in result.get('exports', []) if e.get('tool')==TOOL]
    if not exports:
        return None
    if contract is None:
        raise ValueError('routing_contract: assignment has no delegated routing authority')
    action = exports[-1]['result']
    if (action.get('assignment'),action.get('issue'),action.get('definition')) != (
            result['id'],issue['id'],issue['digest']):
        raise ValueError('assignment: routing action belongs to another assignment or pin')
    plan = action['proposal']
    state = read(db, issue['id'])
    if plan['revision'] != state['revision'] or plan['revision'] != contract['revision']:
        raise ValueError('revision: stale pending route revision; obtain current assignment contract')
    # Core gives field errors at the action. Revalidate the immutable contract here.
    if not plan['steps'] or any(s['stage'] not in contract['allowed_stages'] for s in plan['steps']):
        raise ValueError('steps.stage: outside pinned delegated destinations')
    if plan['resume_stage'] is not None and plan['resume_stage'] not in contract['allowed_resume']:
        raise ValueError('resume_stage: outside approved return points')
    if any(step['stage'] in ('Coder','Repair','Implementer') for step in plan['steps'][:-1]) and plan['resume_stage'] != 'Reviewer':
        raise ValueError('resume_stage: queued authoring must return to independent Reviewer')
    refs = set(contract['receipts'])
    if any(ref not in refs for s in plan['steps'] for ref in s['evidence']):
        raise ValueError('steps.evidence: receipt outside current case contract')
    if any(field in plan for field in ('revised_criteria','outstanding_checks','regression_replacement')) and issue['stage'] != contract.get('mediator_stage'):
        raise ValueError('scope: Mediator must obtain the owner decision')
    if "regression_replacement" in plan:
        regression.validate(plan["regression_replacement"], contract.get("regression_replacement_candidates", []), contract.get("active_regression"))
    # A direct return and every queued correction preserve the same pinned return gates.
    for index, step in enumerate(plan['steps']):
        required = [target for target in contract['allowed_destinations'][step['stage']] if target]
        later = [entry['stage'] for entry in plan['steps'][index+1:]] + [plan['resume_stage']]
        if required and not any(target in later for target in required):
            raise ValueError('resume_stage: correction must retain its independent review return')
    return {**plan, 'action_receipt':exports[-1]['id'], 'proposer':result['id'],
            'binding':contract['case_state'], 'allowed_destinations':contract['allowed_destinations'],
            'approved_scope':contract['approved_scope']}

def apply(db, issue, plan):
    state = read(db, issue['id'])
    if plan['revision'] != state['revision']:
        raise ValueError('revision: proposal superseded')
    old = state['active']
    prefix = [s for s in old['steps'] if s['state']!='pending'] if old else []
    if old:
        state['history'].append({'resolution':'superseded_pending', 'revision':state['revision'], 'proposal':old})
    scope = dict(plan['approved_scope'])
    if 'revised_criteria' in plan:
        scope['revised_criteria'] = plan['revised_criteria']
    if 'outstanding_checks' in plan:
        scope['outstanding_checks'] = list(dict.fromkeys(scope.get('outstanding_checks', []) + plan['outstanding_checks']))
    plan = {**plan, 'approved_scope':scope}
    state['revision'] += 1
    state['active'] = {**plan, 'revision':state['revision'], 'steps':prefix + [
        {'entry':entry, 'state':'pending'} for entry in plan['steps']]}
    save(db, issue['id'], state)

def pending(db, issue, *, state=None):
    state = read(db, issue['id']) if state is None else state
    active = state['active']
    if not active or active.get('suspended'):
        return None
    return next((s for s in active['steps'] if s['state']!='settled'), None)

def admitted(db, issue, ident, receipt):
    state = read(db, issue['id'])
    active = state['active']
    if not active or active.get('suspended'):
        return
    step = next((s for s in active['steps'] if s['state']!='settled'), None)
    if (step and step['state']=='pending' and step['entry']['stage']==issue['stage']
            and receipt.get('id')==ident and receipt.get('state') not in ('allowance-paused','rejected')):
        step.update(state='admitted', assignment=ident, position=issue['position'],
                    dispatch_receipt={'id':ident,'issue':issue['id'],'definition':issue['digest']})
        save(db, issue['id'], state)

def settled(db, issue, result, fallback):
    state = read(db, issue['id'])
    active = state['active']
    if not active:
        return fallback
    step = next((s for s in active['steps'] if s['state']!='settled'), None)
    if active.get('suspended'):
        if result['stage'] != active['recovery_stage'] or result['report']['outcome']!='passed':
            return fallback
        active.pop('suspended')
        active.pop('recovery_stage')
    else:
        if not step or step.get('assignment') != result['id']:
            return fallback
        step.update(state='settled', report=result.get('report_id'), outcome=result['report']['outcome'])
        if result['report']['outcome']!='passed' or result.get('handoff_failure'):
            active.update(suspended=True, recovery_stage=issue['stage'])
            save(db, issue['id'], state)
            return fallback
    remaining = next((s for s in active['steps'] if s['state']=='pending'), None)
    if remaining:
        successor = remaining['entry']['stage']
    else:
        successor = active['resume_stage'] if active['resume_stage'] is not None else fallback
        state['history'].append({'resolution':'completed','revision':state['revision'],'proposal':active})
        state['active'] = None
        state['revision'] += 1
    save(db, issue['id'], state)
    return successor

def clear(db, issue, reason):
    state = read(db, issue)
    if state['active']:
        state['history'].append({'resolution':reason,'revision':state['revision'],'proposal':state['active']})
        state['active'] = None
        state['revision'] += 1
        save(db, issue, state)
