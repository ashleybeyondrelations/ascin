"""Failure-side scheduling over the shared isolated utility lifecycle fixture.

Upstream role/report milestones are fixture data. Independent validation,
signing, Flow scheduling and frozen-parent status polling are real operations.
"""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest

from utility_enrollment_integration import utility_fixture, PROJECT, Flow, Enrollment
from ascin_flow import open_store


def cycle(scheduler):
    """Run the same receive/advance/publish cycle as the installed Flow loop."""
    scheduler.receive()
    scheduler.tick()
    scheduler.publish_compact_status()


def drive(scheduler, child, settled):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        cycle(scheduler)
        row=scheduler.db.execute('SELECT state,detail FROM issues WHERE id=?',(child,)).fetchone()
        if settled(row):
            return dict(row)
        time.sleep(.03)
    raise AssertionError('utility child did not settle: '+str(dict(row)))


class UtilityFailure(unittest.TestCase):
    def count(self,fixture,condition):
        with closing(sqlite3.connect(fixture.state/'coordination.sqlite')) as db:
            return db.execute('SELECT count(*) FROM calls WHERE '+condition).fetchone()[0]

    def test_failed_independent_validation_stops_parent_with_receipt_and_one_child(self):
        manifest=json.loads((PROJECT/'utilities/utility.match-observation.v1/definition.json').read_text())
        # Change only this private reviewed fixture. Its source regression passes,
        # while the independently registered output assertion disagrees with it.
        manifest['check']['expected']['matches']=True
        with tempfile.TemporaryDirectory() as directory, utility_fixture(Path(directory),manifest=manifest) as fixture:
            scheduler=fixture.scheduler
            row=drive(scheduler,fixture.child,lambda row:row['state']=='blocked')
            self.assertIn('tool.check.v1 invocation enroll-utility-',row['detail'])
            self.assertIn('-validate failed:',row['detail'])
            deadline=time.monotonic()+5
            while time.monotonic()<deadline:
                parent=fixture.flow.call('PUT','/production-batch-queue',{})
                cycle(scheduler)
                if parent['stage']=='rejected':break
                time.sleep(.02)
            self.assertEqual(parent['stage'],'rejected',parent)
            failure=parent['proof']['utility_failure']
            self.assertEqual(failure['result']['state'],'blocked')
            self.assertEqual(failure['result']['detail'],row['detail'])
            self.assertTrue(failure['status'])
            self.assertEqual(self.count(fixture,"tool='tool.activate.v1'"),0)
            self.assertEqual(self.count(fixture,"id LIKE 'batch-utility-case-%'"),1)
            self.assertEqual(self.count(fixture,"tool='tool.check.v1' AND state='failed'"),1)
            self.assertIsNone(fixture.flow.call('PUT','/production-batch-queue',{}))
            self.assertEqual(self.count(fixture,"id LIKE 'batch-utility-case-%'"),1)

    def test_unavailable_signer_retries_same_reviewed_child_and_activation(self):
        with tempfile.TemporaryDirectory() as directory, utility_fixture(Path(directory)) as fixture:
            root=Path(directory)
            offline=fixture.private.with_name('temporarily-offline-signer.pem')
            fixture.private.rename(offline)
            try:
                row=drive(fixture.scheduler,fixture.child,
                    lambda row:'signer is temporarily unavailable' in row['detail'])
                self.assertEqual(row['state'],'waiting',row)
                self.assertIn('-activate',row['detail'])
                # Reopen the durable store and construct new services while the
                # protected key remains absent, as Flow does after restart.
                with closing(open_store(root/'flow.sqlite')) as store:
                    scheduler=Flow(store,fixture.flow,fixture.receiver,fixture.isolated_route,fixture.flow)
                    scheduler.utility_enrollment=Enrollment(fixture.manager,fixture.tester,fixture.private)
                    row=drive(scheduler,fixture.child,
                        lambda row:'signer is temporarily unavailable' in row['detail'])
                    self.assertEqual(row['state'],'waiting',row)
                    for _ in range(3):
                        parent=fixture.flow.call('PUT','/production-batch-queue',{})
                        self.assertEqual(parent['stage'],'queued',parent)
                        self.assertEqual(parent['proof']['utility_requests'][fixture.tool]['case'],fixture.child)
                        cycle(scheduler)
                    self.assertEqual(self.count(fixture,"tool='tool.activate.v1'"),0)
                    offline.rename(fixture.private)
                    row=drive(scheduler,fixture.child,lambda row:row['state']=='accepted')
                    self.assertEqual(row['state'],'accepted',row)
                    parent=fixture.flow.call('PUT','/production-batch-queue',{})
                    self.assertEqual(parent['stage'],'planning-checks',parent)
                    self.assertEqual(parent['proof']['utility_requests'][fixture.tool]['case'],fixture.child)
                    self.assertEqual(self.count(fixture,"id LIKE 'batch-utility-case-%'"),1)
                    self.assertEqual(self.count(fixture,"tool='tool.activate.v1' AND state='succeeded'"),1)
                    self.assertEqual(self.count(fixture,"tool='tool.check.v1'"),1)
            finally:
                if offline.exists():offline.rename(fixture.private)


if __name__=='__main__':
    unittest.main(argv=[__import__('sys').argv[0]])
