"""Isolated Flow batch handoff regression. Run with python3 -ISB."""
import copy
import json
from pathlib import Path
import socket
import sys
import tempfile
import unittest

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "flow"))
from ascin_flow import Flow, digest, encode, open_store

ROUTE = json.loads((PROJECT / "flow/native-maintenance.json").read_text())


class IsolatedBatchCore:
    def __init__(self):
        self.batch = None
        self.acceptances = {}
        self.eligible = {}
        self.requests = []
        self.issue_status = []

    def call(self, method, path, body=None):
        self.requests.append((method, path))
        if (method, path) == ("PUT", "/production-batch-queue"):
            return copy.deepcopy(self.batch)
        if method == "GET" and path.startswith("/production-eligibility/"):
            return copy.deepcopy(self.issue_status)
        if method == "PUT" and path.startswith("/production-eligibility/"):
            ident = path.rsplit("/", 1)[1]
            self.eligible[ident] = copy.deepcopy(body)
            return body
        if method == "PUT" and path.startswith("/occurrences/"):
            ident = path.rsplit("/", 1)[1]
            if ident in self.acceptances and self.acceptances[ident] != body:
                raise AssertionError("A replay changed acceptance instructions")
            self.acceptances[ident] = copy.deepcopy(body)
            return {"id": ident, "state": "queued"}
        raise AssertionError((method, path))


class TestBatchFlow(unittest.TestCase):
    def test_describe_adds_waiting_details_to_the_eligible_status(self):
        with tempfile.TemporaryDirectory() as root:
            db = open_store(Path(root) / "flow.sqlite")
            try:
                receiver = IsolatedBatchCore()
                flow = Flow(db, receiver, None, ROUTE, receiver)
                issue = {"id":"alpha", "digest":digest(ROUTE), "stage":"Acceptor",
                         "state":"running", "detail":"", "position":4}
                self.assertNotIn("production_waiting", flow.describe(issue))
                self.assertEqual(receiver.requests, [])

                db.execute("INSERT INTO published_eligibility VALUES (?)", ("alpha",))
                issue["state"] = "eligible"
                self.assertEqual(flow.describe(issue)["production_batches"], [])
                waiting = {"message":"Waiting for an explicit production batch",
                           "disposable_acceptance":"alpha-disposable"}
                receiver.issue_status = {"batches":[], "waiting":waiting}
                status = flow.describe(issue)
                self.assertEqual(status["state"], "eligible")
                self.assertEqual(status["production_batches"], [])
                self.assertEqual(status["production_waiting"], waiting)

                receiver.issue_status = [{"id":"first", "stage":"accepted"}]
                status = flow.describe(issue)
                self.assertEqual(status["state"], "accepted")
                self.assertEqual(status["production_batches"], receiver.issue_status)
                self.assertNotIn("production_waiting", status)
            finally:
                db.close()

    def test_late_job_and_restart_preserve_per_issue_batch_handoff(self):
        network_attempts = []
        original = socket.socket.connect, socket.create_connection, socket.socket.connect_ex

        def forbidden(*args, **kwargs):
            network_attempts.append(args)
            raise AssertionError("Production/network was contacted")

        socket.socket.connect = socket.create_connection = socket.socket.connect_ex = forbidden
        try:
            with tempfile.TemporaryDirectory() as root:
                db_path = Path(root) / "flow.sqlite"
                receiver = IsolatedBatchCore()
                db = open_store(db_path)
                try:
                    flow = Flow(db, receiver, None, ROUTE, receiver)

                    def fixture(issue):
                        with db:
                            db.execute("""INSERT INTO issues(id,job,request,definition,digest,stage,position,state,detail)
                                VALUES(?,?,?,?,?,'Acceptor',4,'eligible','')""",
                                (issue, issue, issue, encode(ROUTE), digest(ROUTE)))
                            evidence = [
                                {"stage":"Implementer","exports":[{"tool":"case.publish.v1","id":issue+"-review"}]},
                                {"stage":"Deploy","id":issue+"-deploy"},
                                {"stage":"Verify","id":issue+"-verify"},
                                {"stage":"Acceptor","id":issue+"-acceptor","report_id":issue+"-disposable"},
                            ]
                            for position, receipt in enumerate(evidence):
                                db.execute("INSERT INTO steps VALUES (?,?,?,'{}',?)",
                                    (issue, position, receipt["stage"], encode(receipt)))

                    fixture("alpha")
                    fixture("beta")
                    flow.tick()
                    flow.tick()
                    self.assertEqual(set(receiver.eligible), {"alpha", "beta"})
                    self.assertEqual(receiver.acceptances, {})
                    self.assertEqual(receiver.eligible["alpha"]["acceptance"], "alpha-disposable")
                    production = {"batch":"first","generation":8,"artifact_sha256":"a"*64,
                                  "commit":"a"*40,"observation":"batch-observation"}
                    receiver.batch = {
                        "id":"first", "stage":"accepting", "proof":{"production":production},
                        "members":[{"issue":issue, "definition":digest(ROUTE),
                            "production_occurrence":issue+"-production", "production_parent":issue+"-acceptor",
                            "disposable_acceptance":issue+"-disposable"} for issue in ("alpha", "beta")],
                    }
                    fixture("late")
                    flow.tick()
                    self.assertEqual(receiver.eligible["late"]["publication"], "late-review")
                    self.assertEqual(set(receiver.acceptances), {"alpha-production", "beta-production"})
                    original_handoff = copy.deepcopy(receiver.acceptances)
                    db.close()
                    db = open_store(db_path)
                    flow = Flow(db, receiver, None, ROUTE, receiver)
                    flow.tick()
                    self.assertEqual(receiver.acceptances, original_handoff)
                    for issue in ("alpha", "beta"):
                        body = receiver.acceptances[issue+"-production"]
                        instructions = json.loads(body["instructions"])
                        self.assertEqual(body["parent"], issue+"-acceptor")
                        self.assertEqual(instructions["production"], production)
                        self.assertEqual(instructions["disposable_acceptance"], issue+"-disposable")
                    self.assertEqual(db.execute("SELECT count(*) FROM published_eligibility").fetchone()[0], 3)
                finally:
                    db.close()
        finally:
            socket.socket.connect, socket.create_connection, socket.socket.connect_ex = original
        self.assertFalse(network_attempts)


if __name__ == "__main__":
    unittest.main(verbosity=2)
