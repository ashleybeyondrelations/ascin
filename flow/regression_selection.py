"""Select exact owner-approved corrections without rewriting historical baselines.

Inputs are settled Flow history, obtained from Core's authenticated assignment exports.
An approval is effective only with the complete saved proposal/report/case binding.
"""
import installed_checks as installed


def selected(history):
    original = next((item['installed_baseline'] for item in history if item.get('installed_baseline')), None)
    if original is None:
        return None
    active = original
    for index, item in enumerate(history):
        replacement = item.get('mediation_route', {}).get('regression_replacement')
        if not replacement:
            continue
        decision = item.get('scope_change_decision', {})
        if decision.get('choice') != 'approve':
            continue
        gate = item.get('scope_change_gate', {})
        binding = gate.get('binding', {})
        if (not binding or decision != {**binding, 'choice':'approve'}
                or binding.get('gate') != item.get('id')
                or binding.get('report') != item.get('report_id')
                or gate.get('proposal') != item.get('mediation_route')):
            raise ValueError('regression_replacement: missing exact authenticated owner decision')
        validate(replacement, candidates(history[:index]), active)
        active = {**original, 'regression':replacement['regression'], 'baseline':replacement['baseline'],
                  'historical':original, 'approval':decision,
                  'approval_chain':active.get('approval_chain', []) + [installed.receipt(item)]}
    return active


def candidates(history):
    original = next((item['installed_baseline'] for item in history if item.get('installed_baseline')), None)
    if original is None:
        return []
    choices = []
    for item in history:
        if item.get('stage') != 'Tester':
            continue
        # Both exports must belong to the same Tester assignment, not just the same case.
        artifacts = {e['id']:e.get('result') for e in item.get('exports', []) if e['tool']=='artifact.put.v1'}
        for entry in item.get('exports', []):
            check = entry.get('result') or {}
            ref = check.get('regression')
            if (entry['tool']=='case.check.v1' and check.get('passed') is False
                    and check.get('patch') is None and check.get('base')==original['base']
                    and installed.reference(ref) and artifacts.get(ref['invocation'])==ref):
                choice = {'regression':ref, 'baseline':entry['id']}
                if choice not in choices:
                    choices.append(choice)
    return choices


def validate(replacement, choices, active):
    if (not isinstance(replacement, dict)
            or set(replacement)!={'previous','regression','baseline','reason'}
            or active is None or replacement['previous']!=active['regression']
            or replacement['regression']==replacement['previous']
            or {'regression':replacement['regression'], 'baseline':replacement['baseline']} not in choices
            or not isinstance(replacement['reason'], str) or not replacement['reason'].strip()
            or len(replacement['reason'].encode())>768):
        raise ValueError('regression_replacement: select the active test and an exact Tester-authored failing baseline from this case')


def retained_patches(history, result):
    """A current authorized artifact read binds reuse to the exact retained case patch."""
    retained = [item['installed_patch'] for item in history if item.get('installed_patch')]
    retained += [ref for item in history for ref in item.get('installed_handoff_rejection', {}).get('retained_patches', [])
                 if installed.reference(ref)]
    reads = [e.get('result', {}).get('reference') for e in result.get('exports', []) if e['tool']=='artifact.read.v1']
    return [ref for ref in retained if ref in reads]


def verify_selection(saved, fetch, artifact_author, issue, definition):
    """Rebuild the approval chain from authenticated Core occurrences at delivery."""
    historical = saved.get('historical', saved)
    original_tester = fetch(historical['tester']['occurrence'])
    def same_case(item, role):
        if (item.get('role') != role or item.get('issue') != issue
                or item.get('definition') != definition or item.get('state') != 'succeeded'):
            raise ValueError('regression replacement receipt outside case or source pin')
    same_case(original_tester, 'tester.flow.v1')
    original = installed.baseline(original_tester)
    if original != historical:
        raise ValueError('historical baseline differs from authenticated Tester')
    history = [{**original_tester, 'stage':'Tester', 'installed_baseline':original}]
    for ref in saved.get('approval_chain', []):
        mediator = fetch(ref['occurrence'])
        same_case(mediator, 'mediator.flow.v1')
        if installed.receipt(mediator) != ref or mediator.get('report', {}).get('outcome') != 'passed':
            raise ValueError('replacement approval report differs')
        import hashlib
        import json
        route = next((e['result']['proposal'] for e in reversed(mediator.get('exports', []))
                      if e['tool']=='case.route.v1'), None)
        detail = mediator['report']['detail']
        plan = route if route is not None else json.loads(detail)
        replacement = plan['regression_replacement']
        author = artifact_author(replacement['regression']['invocation'])
        same_case(author, 'tester.flow.v1')
        history.append({**author, 'stage':'Tester'})
        proposal_bytes = (json.dumps(route, sort_keys=True, separators=(',', ':'), ensure_ascii=False)
                          if route is not None else detail).encode()
        binding = {'issue':issue, 'definition':definition, 'gate':mediator['id'],
                   'report':mediator['report_id'], 'proposal_sha256':hashlib.sha256(proposal_bytes).hexdigest()}
        decision = json.loads(mediator['continuation'])
        history.append({**mediator, 'mediation_route':plan, 'scope_change_decision':decision,
                        'scope_change_gate':{'binding':binding, 'proposal':plan}})
    rebuilt = selected(history)
    if rebuilt != saved:
        raise ValueError('active regression differs from authenticated approval chain')
    return rebuilt
