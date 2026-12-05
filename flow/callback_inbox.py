"""Persist disposable Flow callbacks and return delivery evidence through Core."""
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import sys
import time

from ascin_flow import Client, encode
import originating_thread as thread
from runtime_install import read


RECEIVER = "flow-callback-inbox"
SITE = "ascin-callback-inbox"
SCOPE_TOOL = "flow.owner-scope-inbox.v1"
ACCEPTANCE_TOOL = "flow.owner-acceptance-inbox.v1"
SCOPE_JOB = "flow-disposable-scope-inbox"
ACCEPTANCE_JOB = "flow-disposable-acceptance-inbox"
SCOPE_SENDER = "flow-disposable-scope-delivery"
ACCEPTANCE_SENDER = "flow-disposable-acceptance-delivery"
SCOPE_SUBSCRIPTION = "flow-disposable-scope-notices"
ACCEPTANCE_SUBSCRIPTION = "flow-disposable-acceptance-notices"
ALLOWANCE_SUBSCRIPTION = "flow-disposable-allowance-notices"


class RetiredCallback(ValueError):
    pass


def job_data_operation(operation, dataset, core, jobs, **options):
    from job_data_adapters import operate
    return operate("callback-inbox", operation, dataset, core, jobs, **options)


class Inbox:
    def __init__(self, db, config):
        self.db = db
        self.config = config
        self.db.execute("""CREATE TABLE IF NOT EXISTS notices(
            id TEXT PRIMARY KEY, issue TEXT NOT NULL, destination TEXT NOT NULL,
            reference TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL)""")

    def store(self, job, tool, payload):
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='retired_inbox_notices'").fetchone() and self.db.execute(
                "SELECT 1 FROM retired_inbox_notices WHERE id=?", [payload.get("notice")]).fetchone():
            raise RetiredCallback("callback notice expired after explicit job cancellation")
        if (job, tool) == (SCOPE_JOB, SCOPE_TOOL):
            if "allowance" in payload:
                kind, ref = "allowance", thread.allowance_notice(payload)["id"]
            else:
                kind, ref = "scope", payload["gate"]
                if thread.packet_id(payload["issue"], ref) != payload["notice"]:
                    raise ValueError("callback does not match the enrolled case and destination")
        elif (job, tool) == (ACCEPTANCE_JOB, ACCEPTANCE_TOOL):
            kind, ref = "acceptance", payload["report"]
            if thread.acceptance_packet_id(payload["issue"], ref) != payload["notice"]:
                raise ValueError("invalid acceptance notice")
        else:
            raise ValueError("callback is outside the enrolled inbox operations")
        binding = thread.verify_enrollment(payload["enrollment"], self.config["public_key"])
        recipient = self.config["binding"]
        if (binding != {**recipient, "job":self.config["fixture_job"], "issue":payload["issue"]}
                or not thread.core_reference(ref)):
            raise ValueError("callback does not match the enrolled case and destination")
        notice = payload["notice"]
        destination = binding["thread"]
        content = encode({key:value for key,value in payload.items() if key != "enrollment"})
        record = (binding["issue"], destination, ref, kind, content)
        with self.db:
            self.db.execute("INSERT INTO notices VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                            (notice, *record))
            saved = self.db.execute("SELECT issue,destination,reference,kind,payload FROM notices WHERE id=?",
                                    (notice,)).fetchone()
            if saved != record:
                raise ValueError("a previous delivery recorded a different notice")
        # A settled Core receipt exposes only the scoped result. The inbox commits before acknowledging.
        return {"stored":True, "notice":notice, "destination":destination,
                "issue":binding["issue"], "reference":ref}

    def receive(self, receiver):
        work = receiver.call("POST", "/claim")
        if not work:
            return
        try:
            if work.get("retirement_origin_cancelled") is True:
                result = {"retired": True, "withdrawn": True, "error": "callback withdrawn after explicit originating job cancellation"}
            else:
                result = self.store(work["job"], work["tool"], work["input"])
        except RetiredCallback as error:
            result = {"retired": True, "error": str(error)}
        except (KeyError, TypeError, ValueError) as error:
            result = {"error":str(error)}
        receiver.call("PUT", "/outcomes/"+work["id"], {"attempt":work["attempt"], "outcome":result})


def serve(config_path):
    config = read(config_path)
    token = Path(config["credential_file"]).read_text().strip()
    receiver = Client(config["core"]+"/receivers/"+RECEIVER, token)
    os.umask(0o077)
    with closing(sqlite3.connect(config_path.with_suffix(".sqlite"))) as db:
        inbox = Inbox(db, config)
        health_at = 0
        while True:
            try:
                if time.monotonic() >= health_at:
                    receiver.call("PUT", "/connectors/1/health", {"connected":True, "reported_site":SITE})
                    health_at = time.monotonic()+25
                inbox.receive(receiver)
            except OSError as error:
                print(f"Callback inbox communication: {error}", file=sys.stderr, flush=True)
                time.sleep(2)
            time.sleep(.2)


if __name__ == "__main__":
    serve(Path(sys.argv[1]))
