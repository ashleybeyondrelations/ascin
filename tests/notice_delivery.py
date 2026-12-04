"""Public callback recovery preserves old failures and immutable notice identity."""
from pathlib import Path
import hashlib
import json
import sqlite3
import sys
from types import SimpleNamespace
from urllib.error import HTTPError
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
import notice_delivery as notices
import originating_thread as thread

class Client:
    def __init__(self):
        self.receipts = {}
        self.puts = []
        self.resolved = False
        self.disconnect = False
    def call(self, method, path, body=None):
        if path.startswith('/occurrences/'):
            return {'awaiting_owner': not self.resolved, 'continuation': 'answered' if self.resolved else None}
        if '/messages?' in path:
            return [{'id': 'notice', 'position': 7}]
        invocation = path.split('/')[-1]
        if method == 'GET':
            if invocation not in self.receipts:
                raise HTTPError(path, 404, 'missing', {}, None)
            return self.receipts[invocation]
        self.puts.append((invocation, body))
        if self.disconnect:
            self.disconnect = False
            raise ConnectionError('lost before admission')
        self.receipts.setdefault(invocation, {'id':invocation, 'state':'queued'})


def run():
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.executescript('CREATE TABLE issues(id TEXT,state TEXT); INSERT INTO issues VALUES("case","waiting");'
                     'CREATE TABLE originating_thread_outbox(packet TEXT,issue TEXT,job TEXT,topic TEXT,body TEXT,sent INT);'
                     'CREATE TABLE active_allowance_pauses(issue TEXT);')
    body = {'notice':'notice', 'gate':'gate', 'enrollment':{'signature':'signed-original'}}
    db.execute('INSERT INTO originating_thread_outbox VALUES(?,?,?,?,?,1)',
               ('notice','case',thread.JOB,thread.TOPIC,json.dumps(body)))
    db.commit()
    client = Client()
    flow = SimpleNamespace(db=db, core=client, thread_delivery=client, acceptance_delivery=client)
    original = ('cb-' + hashlib.sha256(notices.encode(['flow-owner-scope',7]).encode()).hexdigest())[:59]
    client.receipts[original] = {'id':original, 'state':'failed', 'detail':'active writer legacy failure'}
    client.disconnect = True
    notices.tick(flow, now=1)
    first = client.puts[0]
    assert first[1]['input'] == body
    # Restart-like invocation retry reuses durable intent after a lost PUT.
    notices.tick(flow, now=32)
    assert client.puts[1] == first
    invocation = first[0]
    client.receipts[invocation] = {'id':invocation, 'state':'succeeded', 'result':{
        'notice':'notice','queue_id':'queue-1','delivery':'queued-resume-unconfirmed','diagnostic':'writer active'}}
    notices.tick(flow, now=63)
    refreshed = client.puts[-1][0]
    assert refreshed != invocation and client.puts[-1][1]['input'] == body
    client.receipts[refreshed] = {'id':refreshed, 'state':'succeeded', 'result':{
        'notice':'notice','queue_id':'queue-1','follow_up':'item-1','delivery':'confirmed'}}
    notices.tick(flow, now=94)
    [status] = notices.describe(db, 'case')
    assert status['state'] == 'confirmed' and status['detail']['follow_up'] == 'item-1'
    assert len(status['receipts']) == 3 and status['receipts'][0]['state'] == 'failed'
    count = len(client.puts)
    notices.tick(flow, now=125)
    assert len(client.puts) == count
    # Resolved gates produce no new invocation and preserve all receipts.
    with db:
        db.execute('DELETE FROM owner_delivery_status')
    client.resolved = True
    notices.tick(flow, now=150)
    assert notices.describe(db,'case')[0]['state'] == 'resolved-before-delivery'
    assert len(client.puts) == count
    print('notice delivery reconciliation passed')

if __name__ == '__main__':
    run()
