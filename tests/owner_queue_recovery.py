"""Owner queue acknowledgments survive restart without duplicate enqueue."""
from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'flow'))
from thread_relay import AppError, CodexQueue, ThreadRelay, open_posts
from unittest.mock import patch
from types import SimpleNamespace

class App:
    thread_id = 'owner-thread'
    def __init__(self):
        self.sends = 0
        self.queued = None
        self.item = None
        self.disconnect = False
        self.busy = True
        self.starts = 0
    def check(self):
        pass
    def queue(self, message):
        self.sends += 1
        self.queued = 'queue-1'
        if self.disconnect:
            raise AppError('disconnected after accepted')
        return {'follow_up': self.queued, 'delivery': 'queued-resume-unconfirmed', 'diagnostic': 'active writer'}
    def queued_post(self, message):
        return self.queued
    def recorded_post(self, message):
        return self.item
    def resume_queued(self, queue_id):
        assert queue_id == self.queued
        if self.busy:
            raise AppError('active writer')
        self.starts += 1
        self.queued = None
        return 'turn-1'

def run():
    queued = CodexQueue('codex-fixture', 'owner@example.invalid', 'owner-thread', '/socket-fixture')
    def command(argv, **kwargs):
        assert argv == ['codex-fixture', 'queue', '--thread', 'owner-thread', '--resume', '--message', 'exact notice', '--remote', 'unix:///socket-fixture']
        return SimpleNamespace(returncode=0, stdout='Queued message queue-1 for thread owner-thread.\n', stderr='warning: already has an active writer\n')
    with patch('thread_relay.subprocess.run', command), patch('thread_relay.time.sleep'):
        result = queued.queue('exact notice')
        assert result == {'follow_up':'queue-1', 'delivery':'queued-resume-unconfirmed', 'diagnostic':'warning: already has an active writer'}
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / 'posts'
        app = App()
        def relay():
            return ThreadRelay(app, 'site', 'owner', None, open_posts(path), 'core')
        r = relay()
        result = r.owner_post('scope', 'binding+content', 'message')
        assert result['delivery'] == 'queued-resume-unconfirmed' and result['queue_id'] == 'queue-1'
        r.posts.close()
        r = relay()
        assert r.owner_post('scope', 'binding+content', 'message')['queue_id'] == 'queue-1'
        assert app.sends == 1
        app.busy = False
        assert r.reconcile_owner('scope')['processing'] == 'turn-1'
        r.reconcile_owner('scope')
        assert app.starts == 1 and app.sends == 1
        app.item = 'item-1'
        assert r.reconcile_owner('scope')['follow_up'] == 'item-1'
        try:
            r.owner_post('scope', 'changed', 'message')
            assert False
        except ValueError:
            pass
        app.item = None
        app.disconnect = True
        app.busy = True
        assert r.owner_post('allowance', 'allowance-content', 'allowance')['queue_id'] == 'queue-1'
        assert app.sends == 2
        r.owner_post('allowance', 'allowance-content', 'allowance')
        assert app.sends == 2
        app.queued = None
        with r.posts:
            r.posts.execute('INSERT INTO follow_ups VALUES(?,?,NULL)', ('legacy', 'legacy-content'))
        assert r.owner_post('legacy', 'legacy-content', 'legacy')['delivery'] == 'uncertain'
        assert app.sends == 2
        # Another relay can reconcile during the send but cannot claim it.
        app.disconnect = False
        second = relay()
        original_queue = app.queue
        def competing(message):
            second.owner_post('competing', 'same-content', message)
            return original_queue(message)
        app.queue = competing
        before = app.sends
        r.owner_post('competing', 'same-content', 'competing-message')
        assert app.sends == before + 1
        second.posts.close()
        # Preflight rejection leaves a reservation explicitly safe to retry.
        app.queue = original_queue
        def rejected():
            raise AppError('account mismatch before send')
        app.check = rejected
        before = app.sends
        try:
            r.owner_post('preflight', 'preflight-content', 'preflight-message')
            assert False
        except AppError:
            pass
        assert app.sends == before
        assert r.posts.execute("SELECT phase FROM owner_deliveries WHERE notice='preflight'").fetchone()[0] == 'pending'
        app.check = lambda: None
        r.owner_post('preflight', 'preflight-content', 'preflight-message')
        assert app.sends == before + 1
        r.posts.close()

if __name__ == '__main__':
    run()
    print('owner queue recovery passed')
