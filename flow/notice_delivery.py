"""Public Core receipt reconciliation for durable originating-thread callbacks."""
import hashlib
import json
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
import originating_thread as thread

SUBSCRIPTIONS = {thread.TOPIC: 'flow-owner-scope',
                 thread.ALLOWANCE_TOPIC: 'flow-owner-allowance',
                 thread.ACCEPTANCE_TOPIC: 'flow-owner-acceptance'}
TERMINAL = {'confirmed', 'uncertain', 'failed', 'resolved-before-delivery', 'poll-limit'}
MAX_REFRESHES = 32
REFRESH_SECONDS = 30


def encode(value):
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False)


def initialize(db):
    db.execute('CREATE TABLE IF NOT EXISTS owner_delivery_status('
               'packet TEXT PRIMARY KEY, state TEXT NOT NULL, detail TEXT NOT NULL, '
               'invocation TEXT, generation INTEGER NOT NULL DEFAULT 0, next_poll REAL NOT NULL DEFAULT 0)')
    db.execute('CREATE TABLE IF NOT EXISTS owner_delivery_receipts('
               'packet TEXT NOT NULL, invocation TEXT NOT NULL, receipt TEXT NOT NULL, '
               'PRIMARY KEY(packet,invocation))')


def describe(db, issue):
    initialize(db)
    rows = db.execute('SELECT s.* FROM owner_delivery_status s JOIN originating_thread_outbox o '
                      'ON o.packet=s.packet WHERE o.issue=? ORDER BY o.rowid', (issue,)).fetchall()
    return [dict(row) | {'detail': json.loads(row['detail']), 'receipts': [json.loads(r[0]) for r in
             db.execute('SELECT receipt FROM owner_delivery_receipts WHERE packet=? ORDER BY rowid',
                        (row['packet'],))]} for row in rows]


def resolved(flow, outbox, body):
    issue = flow.db.execute('SELECT state FROM issues WHERE id=?', (outbox['issue'],)).fetchone()
    if issue and issue['state'] in ('cancelled', 'canceled'):
        return 'case cancelled'
    if outbox['topic'] == thread.TOPIC:
        gate = flow.core.call('GET', '/occurrences/' + body['gate'])
        if not gate.get('awaiting_owner') or gate.get('continuation') is not None:
            return 'owner gate already resolved'
    if outbox['topic'] == thread.ALLOWANCE_TOPIC:
        if not flow.db.execute('SELECT 1 FROM active_allowance_pauses WHERE issue=?',
                               (outbox['issue'],)).fetchone():
            return 'allowance pause already resolved'
    return None


def save(db, packet, state, detail, invocation=None, generation=0, next_poll=0):
    with db:
        db.execute('INSERT INTO owner_delivery_status VALUES(?,?,?,?,?,?) ON CONFLICT(packet) '
                   'DO UPDATE SET state=excluded.state,detail=excluded.detail,invocation=excluded.invocation,'
                   'generation=excluded.generation,next_poll=excluded.next_poll',
                   (packet, state, encode(detail), invocation, generation, next_poll))


def tick(flow, now=None):
    """Reconcile at most one eligible notice per tick; retain every settled receipt."""
    initialize(flow.db)
    now = time.time() if now is None else now
    rows = flow.db.execute('SELECT o.* FROM originating_thread_outbox o LEFT JOIN owner_delivery_status s '
                           'ON s.packet=o.packet WHERE (s.packet IS NULL OR s.next_poll<=?) '
                           'AND (s.state IS NULL OR s.state NOT IN (?,?,?,?,?)) ORDER BY o.rowid LIMIT 1',
                           (now, *sorted(TERMINAL))).fetchall()
    for outbox in rows:
        packet, body = outbox['packet'], json.loads(outbox['body'])
        client = flow.acceptance_delivery if outbox['topic'] == thread.ACCEPTANCE_TOPIC else flow.thread_delivery
        if client is None:
            return
        prior = flow.db.execute('SELECT * FROM owner_delivery_status WHERE packet=?', (packet,)).fetchone()
        generation = prior['generation'] if prior else 0
        invocation = prior['invocation'] if prior else None
        try:
            if reason := resolved(flow, outbox, body):
                save(flow.db, packet, 'resolved-before-delivery', {'reason': reason,
                     'decision_authority': 'Core rejects obsolete owner decisions'}, invocation, generation)
                return
            if not outbox['sent']:
                save(flow.db, packet, 'pending', {'publication': 'pending'}, next_poll=now+REFRESH_SECONDS)
                return
            if invocation is None:
                after = 0
                found = None
                # Bounded history read; a later tick can retry discovery.
                for _ in range(10):
                    history = client.call('GET', '/jobs/' + outbox['job'] + '/messages?' +
                                          urlencode({'issue': outbox['issue'], 'after': after}))
                    found = next((p for p in history if p['id'] == packet), None)
                    if found or len(history) < 100:
                        break
                    after = history[-1]['position']
                if not found:
                    save(flow.db, packet, 'pending', {'diagnostic': 'published packet not found in bounded history'},
                         next_poll=now+REFRESH_SECONDS)
                    return
                digest = hashlib.sha256(encode([SUBSCRIPTIONS[outbox['topic']], found['position']]).encode()).hexdigest()
                invocation = ('cb-' + digest)[:59]
            try:
                receipt = client.call('GET', '/invocations/' + invocation)
            except HTTPError as error:
                if error.code != 404:
                    raise
                if generation > 0:
                    client.call('PUT', '/invocations/' + invocation,
                                {'job': outbox['job'], 'tool': thread.TOOL, 'input': body})
                save(flow.db, packet, 'pending', {'diagnostic': 'Core subscription admission pending'}, invocation,
                     generation, now+REFRESH_SECONDS)
                return
            with flow.db:
                flow.db.execute('INSERT INTO owner_delivery_receipts VALUES(?,?,?) ON CONFLICT(packet,invocation) '
                                'DO UPDATE SET receipt=excluded.receipt', (packet, invocation, encode(receipt)))
            if receipt['state'] not in ('succeeded', 'failed', 'cancelled', 'canceled'):
                save(flow.db, packet, 'pending', {'core_state': receipt['state']}, invocation, generation, now+REFRESH_SECONDS)
                return
            result = receipt.get('result') or {}
            if result.get('follow_up'):
                save(flow.db, packet, 'confirmed', result, invocation, generation)
                return
            if result.get('delivery') == 'uncertain':
                save(flow.db, packet, 'uncertain', result, invocation, generation)
                return
            if receipt['state'] != 'succeeded' and generation > 0:
                save(flow.db, packet, 'failed', receipt, invocation, generation)
                return
            if generation >= MAX_REFRESHES:
                save(flow.db, packet, 'poll-limit', result | {'diagnostic': 'bounded receipt refresh limit reached'}, invocation, generation)
                return
            # Stable input preserves the original signed enrollment and notice ID.
            # Durable intent precedes the idempotent PUT; retries reuse this ID.
            generation += 1
            invocation = 'owner-refresh-' + hashlib.sha256(encode([packet, generation]).encode()).hexdigest()[:48]
            save(flow.db, packet, 'queued' if result.get('queue_id') else 'pending', result,
                 invocation, generation, now+REFRESH_SECONDS)
            client.call('PUT', '/invocations/' + invocation,
                        {'job': outbox['job'], 'tool': thread.TOOL, 'input': body})
        except (HTTPError, URLError, TimeoutError, ConnectionError) as error:
            detail = json.loads(prior['detail']) if prior else {}
            detail['diagnostic'] = str(error)
            save(flow.db, packet, 'pending', detail, invocation, generation, now+REFRESH_SECONDS)
