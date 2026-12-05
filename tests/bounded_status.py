"""Bounded real-Core observations, legacy detail and retired receipt replay."""
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import Mock
from urllib.error import HTTPError

from git_pin import fixture_repository, hub, PROJECT
sys.path.insert(0, str(PROJECT/"flow"))
from ascin_flow import Client, COMPACT_STATUS_TOOL, Flow, digest, encode, open_store
from enroll import enroll
from runtime_probe import observe_status


class BoundedStatus(unittest.TestCase):
    def test_real_core_bounded_reads_legacy_detail_and_exact_expired_retry(self):
        class Admin:
            def __init__(self, api): self.api, self.url = api, api.url
            def call(self, method, path, body=None):
                return self.api(path, (body if body is not None else {}) if method == "PUT" else None)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with hub(fixture_repository(root/"repo"), root/"core") as api:
                definition = json.loads((PROJECT/"flow/patch-maintenance.json").read_text())
                keys = root/"keys"
                enroll(api.url, keys, definition, admin=Admin(api))
                owner = Client(api.url, (keys/"flow-route").read_text().strip())
                receiver = Client(api.url+"/receivers/flow", (keys/"flow-receiver").read_text().strip())
                owner.call("PUT", "/jobs/status-owner", {"receiver":"flow","job_type":"ascin.monitor.v1"})
                for name, tool in (("start","flow.start.v1"),("detail","flow.status.v1"),("compact",COMPACT_STATUS_TOOL)):
                    api("/grants/status-"+name,{"recipient":"flow-route","job":"status-owner","tool":tool})
                with open_store(root/"flow.sqlite") as flow_db:
                    flow = Flow(flow_db, owner, receiver, definition, owner)
                    owner.call("PUT", "/invocations/status-case", {"job":"status-owner","tool":"flow.start.v1",
                                                                "input":{"request":"Observe this fixture."}})
                    flow.receive()
                    large = "Detailed authorized evidence. " * 200
                    with flow_db:
                        for position in range(40):
                            receipt = {"id":"occ-"+str(position),"stage":"Tester","state":"succeeded",
                                       "report_id":"report-"+str(position),"report":{"outcome":"passed","detail":large},
                                       "observed":{"large":large,"numeric":0.00001}}
                            flow_db.execute("INSERT INTO steps VALUES(?,?,?,?,?)", ("status-case",position,"Tester",None,encode(receipt)))
                        flow_db.execute("UPDATE issues SET state='waiting',position=39,detail='Owner decision pending' WHERE id='status-case'")
                    flow.publish_compact_status()
                    status = owner.call("GET", "/flow-status/status-case")
                    self.assertLess(len(encode(status)), 16384)
                    self.assertEqual(len(status["steps"]),16)
                    self.assertEqual(status["step_count"],40)
                    self.assertNotIn("Detailed authorized evidence",encode(status))
                    core_db = root/"core/coordination.sqlite"
                    def counts():
                        with sqlite3.connect(core_db) as db:
                            return tuple(db.execute("SELECT count(*) FROM "+table).fetchone()[0]
                                         for table in ("calls","packets","receiver_attempts","compact_flow_status"))
                    before = counts()
                    for _ in range(100): self.assertEqual(owner.call("GET", "/flow-status/status-case"),status)
                    self.assertEqual(counts(),before)
                    # The routine receipt identity depends on the revision, never wall time or scenario step.
                    ident = "scenario-status-"+digest(["status-case",status["observation_revision"]])[:40]
                    payload = {"job":"status-owner","tool":COMPACT_STATUS_TOOL,
                               "input":{"issue":"status-case","revision":status["observation_revision"]}}
                    owner.call("PUT", "/invocations/"+ident,payload)
                    flow.receive()
                    before = counts()
                    for _ in range(10): self.assertEqual(observe_status(owner,"status-case","status-owner"),(status,ident))
                    self.assertEqual(counts(),before)
                    # A legacy caller still receives the exact complete history.
                    owner.call("PUT", "/invocations/status-detail", {"job":"status-owner","tool":"flow.status.v1","input":{"issue":"status-case"}})
                    flow.receive()
                    detailed = owner.call("GET", "/invocations/status-detail")["result"]
                    self.assertEqual(len(detailed["steps"]),40)
                    self.assertEqual(detailed["steps"][0]["receipt"]["observed"]["large"],large)
                    with sqlite3.connect(core_db) as db, db:
                        attempt, original = db.execute("SELECT attempt,outcome FROM receiver_attempts WHERE invocation='status-detail'").fetchone()
                        tombstone = {"retired":True,"reason":"status-observation-retired","invocation":"status-detail","policy_version":1}
                        db.execute("INSERT INTO retired_observations VALUES(?,?,?,1)",("status-detail",attempt,hashlib.sha256(original.encode()).hexdigest()))
                        db.execute("UPDATE calls SET result=? WHERE id='status-detail'",(encode(tombstone),))
                        db.execute("UPDATE receiver_attempts SET outcome=? WHERE invocation='status-detail'",(encode(tombstone),))
                    report = {"attempt":attempt,"outcome":json.loads(original)}
                    self.assertTrue(receiver.call("PUT","/outcomes/status-detail",report)["retired"])
                    report["outcome"]["detail"]="changed"
                    with self.assertRaises(HTTPError) as changed: receiver.call("PUT","/outcomes/status-detail",report)
                    self.assertEqual(changed.exception.code,409)
                    retired_ack = {"attempt":attempt,"outcome":tombstone,"retired_outcome_sha256":hashlib.sha256(original.encode()).hexdigest()}
                    self.assertTrue(receiver.call("PUT","/outcomes/status-detail",retired_ack)["retired"])
                    self.assertEqual(owner.call("GET","/invocations/status-detail")["result"],tombstone)
                    with flow_db:
                        flow_db.execute("UPDATE replies SET outcome=? WHERE id='status-detail'",(encode(tombstone),))
                        flow_db.execute("INSERT INTO retired_replies VALUES(?,?,?,1)",("status-detail",attempt,hashlib.sha256(original.encode()).hexdigest()))
                    replay = {"id":"status-detail","attempt":attempt,"tool":"flow.status.v1",
                              "job":"status-owner","input":{"issue":"status-case"}}
                    flow.receiver = Mock()
                    flow.receiver.call.side_effect = lambda method,path,body=None: replay if path=="/claim" else receiver.call(method,path,body)
                    flow.receive()
                    self.assertEqual(flow.receiver.call.call_args.args[2],retired_ack)
                    with sqlite3.connect(core_db) as db, db:
                        db.execute("INSERT INTO retired_call_identities VALUES(?,?,?,?,?,?,1)",
                                   ("deleted-observation",COMPACT_STATUS_TOOL,"status-owner","participant:flow-route",digest({}),"succeeded"))
                    for method in ("GET","PUT"):
                        with self.assertRaises(HTTPError) as expired:
                            owner.call(method,"/invocations/deleted-observation",payload if method=="PUT" else None)
                        self.assertEqual(expired.exception.code,410)
                    token = "unrelated-observer-token-with-32-characters"
                    api("/participants/unrelated-status",{"receiver":"flow","role":"monitor.v1",
                        "token_sha256":hashlib.sha256(token.encode()).hexdigest()})
                    stranger = Client(api.url,token)
                    with self.assertRaises(HTTPError) as forbidden: stranger.call("GET","/flow-status/status-case")
                    self.assertEqual(forbidden.exception.code,403)


if __name__ == "__main__": unittest.main(argv=[sys.argv[0]])
