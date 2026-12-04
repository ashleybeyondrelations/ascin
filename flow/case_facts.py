"""Pinned, machine-attested inputs to configured Flow stages.

Only the initial settled-report.v1 schema is supported. Requirements are part of
an immutable Flow definition; editable notes and manifest aliases are navigation.
"""
import json

SCHEMA = 'settled-report.v1'


def pin(core, issue, spec, node, history):
    requirements = node.get('case_facts', [])
    if not isinstance(requirements, list) or len(requirements) > 32:
        raise ValueError('case_facts must be a bounded list')
    pins = []
    latest = {item['stage']: item for item in history}
    for requirement in requirements:
        if not isinstance(requirement, dict) or set(requirement) != {'stage', 'schema', 'outcome'}:
            raise ValueError('case fact requires exactly stage, schema and outcome')
        if requirement['schema'] != SCHEMA:
            raise ValueError('unsupported case fact schema: ' + str(requirement['schema']))
        stage = requirement['stage']
        if not isinstance(stage, str):
            raise ValueError('case fact stage must name a configured role stage')
        source = spec['steps'].get(stage, {})
        prior = latest.get(stage)
        if not prior or not source.get('role') or not prior.get('report_id'):
            raise ValueError('case fact requires a settled role stage: ' + str(stage))
        if requirement['outcome'] not in ('passed', 'failed', 'blocked', 'clarification', 'mediate'):
            raise ValueError('invalid case fact outcome')
        admitted = next(index for index, item in enumerate(history) if item is prior)
        if any(item.get('scope_change_decision', {}).get('choice') == 'approve'
               for item in history[admitted + 1:]):
            raise ValueError('case fact predates approved scope change; rerun ' + stage)
        req = {'case': issue['id'], 'definition': issue['digest'], 'writer': source['role'],
               'receipt': prior['report_id'], 'schema': SCHEMA}
        fact = core.call('PUT', '/occurrences/' + prior['id'] + '/case-fact', req)
        content = fact.get('content', {})
        if (fact.get('case') != issue['id'] or fact.get('section') != 'reviewed/facts/' + prior['id']
                or fact.get('revision') != 1 or fact.get('writer') != source['role']
                or fact.get('receipt') != prior['report_id'] or fact.get('occurrence') != prior['id']
                or content.get('schema') != SCHEMA or content.get('occurrence') != prior['id']
                or content.get('definition') != issue['digest'] or content.get('role') != source['role']
                or content.get('report') != prior['report_id']
                or content.get('outcome') != requirement['outcome']
                or content.get('outcome') != prior['report']['outcome']
                or not isinstance(content.get('source_pin'), dict)
                or json.loads(fact.get('source_pin', 'null')) != content['source_pin']):
            raise ValueError('untrusted or stale case fact for ' + stage)
        pins.append({'stage': stage, 'case': fact['case'], 'section': fact['section'],
                     'revision': fact['revision'], 'sha256': fact['sha256'],
                     'writer': fact['writer'], 'occurrence': prior['id'],
                     'receipt': fact['receipt'], 'source_pin': content['source_pin'],
                     'schema': SCHEMA, 'outcome': content['outcome'],
                     'manifest_input': content.get('manifest_input')})
    return pins
