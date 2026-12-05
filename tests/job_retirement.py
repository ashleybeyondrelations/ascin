"""Real Core authorization and exact receiver replay for Flow job retirement.

The receiver outcome is a protocol fixture; dataset backup/removal is tested by
the dataset owners. These checks exercise actual grants, cancellation and claims.
"""
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from urllib.error import HTTPError

from git_pin import fixture_repository, hub, PROJECT
sys.path.insert(0, str(PROJECT/"flow"))
from ascin_flow import Client
from enroll import enroll

TOOL = "flow.job-retire.v1"


class JobRetirement(unittest.TestCase):
    def test_cancellation_withdraws_only_queued_notices_and_flags_running_origin(self):
        class Admin:
            def __init__(self, api): self.api, self.url = api, api.url
            def call(self, method, path, body=None):
                return self.api(path, (body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with hub(fixture_repository(root/"repo"), root/"core") as api:
                keys = root/"keys"
                enroll(api.url, keys, json.loads((PROJECT/"flow/patch-maintenance.json").read_text()), admin=Admin(api))
                owner = Client(api.url, (keys/"flow-route").read_text().strip())
                receiver = Client(api.url+"/receivers/flow", (keys/"flow-receiver").read_text().strip())
                for job in ("cancel-origin","neighbor-origin"):
                    owner.call("PUT","/jobs/"+job,{"receiver":"flow","job_type":"ascin.monitor.v1"})
                    api("/invocations/"+job+"-case",{"job":job,"tool":"flow.start.v1","input":{"request":"Notice fixture"}})
                    work = receiver.call("POST","/claim")
                    receiver.call("PUT","/outcomes/"+work["id"],{"attempt":work["attempt"],"outcome":{"issue":work["id"]}})
                # The service scope belongs to another owner. Cancelling an
                # originating case must not cancel the shared delivery service.
                api("/jobs/notice-service",{"receiver":"flow","job_type":"ascin.monitor.v1"})
                tools = ("flow.owner-scope-notice.v1","flow.owner-scope-inbox.v1","flow.owner-acceptance-inbox.v1")
                substantive = "fixture.substantive-notice.v1"
                # These are receiver protocol fixtures: no desktop or inbox is
                # contacted. The Core sees the real signed-enrollment shape;
                # signature verification remains the owning receiver's check.
                for tool in (*tools, substantive):
                    api("/connectors/flow/operations/"+tool,{"description":"Cancellation protocol fixture",
                        "input_schema":{"type":"object"},"output_schema":{"type":"object"}})
                def notice(ident, tool=tools[0], origin="cancel-origin", bound=None):
                    payload = {"issue":origin+"-case","notice":ident,"enrollment":{
                        "app_user":"fixture","host":"fixture","issue":origin+"-case","job":bound or origin,
                        "owner":"flow-route","signature":"receiver-verifies-signature","thread":"fixture-thread"}}
                    return api("/invocations/"+ident,{"job":"notice-service","tool":tool,"input":payload})
                notice("notice-running")
                running = receiver.call("POST","/claim")
                self.assertFalse(running["retirement_origin_cancelled"])
                for index, tool in enumerate(tools): notice("notice-queued-"+str(index),tool)
                notice("notice-neighbor",origin="neighbor-origin")
                notice("notice-mismatched-binding",origin="neighbor-origin",bound="cancel-origin")
                notice("notice-substantive",substantive)
                owner.call("PUT","/jobs/cancel-origin/cancel",{})
                for index in range(len(tools)):
                    call = api("/invocations/notice-queued-"+str(index))
                    self.assertEqual(call["state"],"cancelled")
                    self.assertIn("Originating job cancelled",call["detail"])
                    self.assertTrue(api("/invocations/notice-queued-"+str(index)+"/timing")["cancel_requested"])
                for ident in ("notice-neighbor","notice-mismatched-binding","notice-substantive"):
                    self.assertEqual(api("/invocations/"+ident)["state"],"remote-queued")
                self.assertEqual(api("/invocations/notice-running")["state"],"remote-running")
                with sqlite3.connect(root/"core/coordination.sqlite") as db:
                    self.assertIsNone(db.execute("SELECT outcome FROM receiver_attempts WHERE invocation='notice-running'").fetchone()[0])
                replay = receiver.call("POST","/claim")
                self.assertEqual(replay["id"],running["id"])
                self.assertEqual(replay["attempt"],running["attempt"])
                self.assertTrue(replay["retirement_origin_cancelled"])
                receiver.call("PUT","/outcomes/"+replay["id"],{"attempt":replay["attempt"],"outcome":{
                    "retired":True,"withdrawn":True,"error":"originating job cancelled"}})
                for ident in ("notice-neighbor","notice-mismatched-binding","notice-substantive"):
                    work = receiver.call("POST","/claim")
                    self.assertEqual(work["id"],ident)
                    if ident == "notice-substantive": self.assertNotIn("retirement_origin_cancelled",work)
                    else: self.assertFalse(work["retirement_origin_cancelled"])
                    receiver.call("PUT","/outcomes/"+ident,{"attempt":work["attempt"],"outcome":{"ok":True}})
                notice("notice-admitted-later")
                late = receiver.call("POST","/claim")
                self.assertTrue(late["retirement_origin_cancelled"])
                self.assertFalse(api("/jobs/notice-service/cancel")["cancelled"])
                self.assertFalse(owner.call("GET","/jobs/neighbor-origin/cancel")["cancelled"])

    def test_owner_cancellation_grants_claim_and_replay_after_target_removal(self):
        class Admin:
            def __init__(self, api): self.api, self.url = api, api.url
            def call(self, method, path, body=None):
                return self.api(path, (body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with hub(fixture_repository(root/"repo"), root/"core") as api:
                keys = root/"keys"
                enroll(api.url, keys, json.loads((PROJECT/"flow/patch-maintenance.json").read_text()), admin=Admin(api))
                owner = Client(api.url, (keys/"flow-route").read_text().strip())
                receiver = Client(api.url+"/receivers/flow", (keys/"flow-receiver").read_text().strip())
                token = "foreign-retirement-owner-private-token"
                api("/participants/foreign-owner", {"receiver":"flow","role":"monitor.v1",
                    "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
                foreign = Client(api.url, token)
                for client, names in ((owner,("retire-control","cancelled-target","live-target")),
                                      (foreign,("foreign-control","foreign-target"))):
                    for name in names:
                        client.call("PUT","/jobs/"+name,{"receiver":"flow","job_type":"ascin.monitor.v1"})
                owner.call("PUT","/jobs/cancelled-target/cancel",{})
                foreign.call("PUT","/jobs/foreign-target/cancel",{})
                def payload(control, target):
                    return {"job":control,"tool":TOOL,"input":{"job":target}}
                def denied(client, ident, request, code=403):
                    with self.assertRaises(HTTPError) as error:
                        client.call("PUT","/invocations/"+ident,request)
                    self.assertEqual(error.exception.code,code)
                denied(owner,"retire-no-grant",payload("retire-control","cancelled-target"))
                for participant, control in (("flow-route","retire-control"),("foreign-owner","foreign-control")):
                    api("/grants/retire-"+participant,{"recipient":participant,"job":control,"tool":TOOL})
                denied(owner,"retire-live",payload("retire-control","live-target"))
                denied(owner,"retire-foreign",payload("retire-control","foreign-target"))
                denied(foreign,"retire-foreign-owned",payload("foreign-control","cancelled-target"))
                request = payload("retire-control","cancelled-target")
                original = owner.call("PUT","/invocations/retire-owned",request)
                self.assertEqual(original["state"],"remote-queued")
                work = receiver.call("POST","/claim")
                self.assertEqual(work["id"],"retire-owned")
                self.assertEqual(work["retirement_request"], {
                    "job":"cancelled-target","cancelled":True,"actor":"participant:flow-route"})
                # Simulate the Core dataset owner's completed removal before
                # Flow's receiver acknowledgment. The retained control call is
                # the exact admitted authority and must survive this gap.
                with sqlite3.connect(root/"core/coordination.sqlite") as db, db:
                    db.execute("PRAGMA foreign_keys=ON")
                    for table, column in (("cancelled_jobs","job"),("job_start_here","job"),("job_source_commits","job")):
                        db.execute("DELETE FROM "+table+" WHERE "+column+"='cancelled-target'")
                    db.execute("DELETE FROM jobs WHERE id='cancelled-target'")
                    db.execute("INSERT INTO retired_job_identities VALUES('cancelled-target',1)")
                replay = receiver.call("POST","/claim")
                self.assertEqual(replay,work)
                self.assertEqual(owner.call("PUT","/invocations/retire-owned",request)["id"],"retire-owned")
                denied(owner,"retire-owned",payload("retire-control","live-target"),409)
                denied(foreign,"retire-owned",payload("foreign-control","foreign-target"))
                outcome = {"job":"cancelled-target","backed_up":True,"retired":True,"archive":"owned-archive-reference"}
                report = {"attempt":work["attempt"],"outcome":outcome}
                receiver.call("PUT","/outcomes/retire-owned",report)
                self.assertEqual(owner.call("PUT","/invocations/retire-owned",request)["result"],outcome)
                receiver.call("PUT","/outcomes/retire-owned",report)
                with self.assertRaises(HTTPError) as conflict:
                    receiver.call("PUT","/outcomes/retire-owned",{**report,"outcome":{"retired":False}})
                self.assertEqual(conflict.exception.code,409)
                denied(owner,"retire-again",request)
                # Existing operator job administration remains valid for legacy
                # ownerless jobs; no new blanket participant permission appears.
                for name in ("operator-control","legacy-target"):
                    api("/jobs/"+name,{"receiver":"flow","job_type":"ascin.monitor.v1"})
                api("/jobs/legacy-target/cancel",{})
                api("/invocations/retire-legacy",payload("operator-control","legacy-target"))
                legacy = receiver.call("POST","/claim")
                self.assertEqual(legacy["retirement_request"],{"job":"legacy-target","cancelled":True,"actor":"operator"})


if __name__ == "__main__": unittest.main(argv=[sys.argv[0]])
