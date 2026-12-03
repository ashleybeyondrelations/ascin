"""Exercise signed baseline custody and tamper rejection without live services."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"flow"))
from native_receiver import reconcile_selected_baseline, install_staged_file
from ascin_flow import encode, Client
from git_pin import HUB, PROJECT


def sha(data):
    return hashlib.sha256(data).hexdigest()


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(encode(value))


class Custody(unittest.TestCase):
    def test_signed_baseline_replay_and_tampering(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); host=root/"disposable"; host.mkdir(); coordinator=root/"production"; coordinator.mkdir()
            binary=b"#!/bin/sh\nexit 0\n"; artifact=sha(binary)
            manifest={"version":1,"target":"linux-x86_64","artifact_sha256":artifact,"schema_version":42,
                      "source":{"commit":"a"*40}}
            manifest_sha=sha(encode(manifest).encode())
            record={"release_id":"fixture-release","manifest":manifest,"manifest_sha256":manifest_sha,
                    "validations":[{"state":"succeeded","evidence":{"manifest_sha256":manifest_sha,
                    "artifact_sha256":artifact,"release_id":"fixture-release","smoke":{"schema_version":42}}}],"rehearsals":[]}
            evidence=encode(record).encode(); evidence_sha=sha(evidence)
            write(host/"releases"/(evidence_sha+".json"),record)
            (host/"artifacts").mkdir(); (host/"artifacts"/artifact).write_bytes(binary)
            (host/"artifacts"/artifact).chmod(0o755)
            key=host/"signer.pem"
            subprocess.run(["openssl","genpkey","-algorithm","Ed25519","-out",key],check=True,capture_output=True)
            (host/"approval.pub").write_bytes(subprocess.check_output(["openssl","pkey","-in",key,"-pubout"]))
            selected={"host_id":"fixture-host","hub_id":"fixture-hub","release_id":"fixture-release",
                "generation":2,"dataset_id":"fixture-data","artifact_sha256":artifact,
                "manifest_sha256":manifest_sha,"schema_version":42}
            approval={"version":1,"action":"activate","expected_generation":1,"transaction_id":"fixture-tx","host_id":"fixture-host","hub_id":"fixture-hub",
                "release_id":"fixture-release","dataset_id":"fixture-data","manifest_sha256":manifest_sha,
                "release_evidence_sha256":evidence_sha}
            write(host/"approvals/fixture-tx.json",approval)
            subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",key,"-in",host/"approvals/fixture-tx.json",
                            "-out",host/"approvals/fixture-tx.sig"],check=True,capture_output=True)
            tx={"phase":"confirmed","target":selected,"approval":approval,
                "approval_sha256":sha((host/"approvals/fixture-tx.json").read_bytes()),
                "signer_sha256":sha((host/"approval.pub").read_bytes())}
            journal={"selected":selected,"pending":None,"hub_id":"fixture-hub","transactions":{"fixture-tx":tx}}
            write(host/"journal.json",journal)
            write(host/"host.json",{"host_id":"fixture-host","hub_id":"fixture-hub","port":9999})
            (host/"service.token").write_text("fixture")
            write(coordinator/"journal.json",{"selected":{"dataset_id":"coordinator-data"},"pending":None})
            expected={**selected,"release":selected["release_id"]}
            database = host/"datasets/fixture-data/coordination.sqlite"
            database.parent.mkdir(parents=True)
            with closing(sqlite3.connect(database)) as db, db:
                db.execute("CREATE TABLE hub_identity (id TEXT PRIMARY KEY)")
                db.execute("INSERT INTO hub_identity VALUES ('fixture-core-identity')")
            serving={"hub":"fixture-core-identity","release":"fixture-release","generation":2,"dataset":"fixture-data",
                     "schema_version":42,"draining":False}
            class Core:
                retained=None
                miss_once=False
                def call(self, method, path, body=None):
                    if path.startswith("/releases/"):
                        if self.miss_once:
                            self.miss_once=False
                            raise HTTPError(path,404,"missing",{},None)
                        if self.retained is None: raise HTTPError(path,404,"missing",{},None)
                        return self.retained["fields"]["record"]
                    if path.startswith("/kinds/"): return None
                    if method=="GET": return self.retained
                    if self.retained is not None: raise HTTPError(path,409,"exists",{},None)
                    self.retained={**body,"revision":1,"owner":"operator"}
                    return self.retained
            core=Core()
            with patch("native_receiver.Client") as client:
                client.return_value.call.return_value=serving
                self.assertEqual(reconcile_selected_baseline(core,coordinator,host,expected),record)
                retained=core.retained
                self.assertEqual(reconcile_selected_baseline(core,coordinator,host,expected),record)
                self.assertIs(core.retained,retained)
                client.return_value.call.return_value={**serving,"hub":"fixture-hub"}
                with self.assertRaisesRegex(ValueError,"not the serving target"):
                    reconcile_selected_baseline(core,coordinator,host,expected)
                client.return_value.call.return_value=serving
                core.miss_once=True
                self.assertEqual(reconcile_selected_baseline(core,coordinator,host,expected),record)
                self.assertIs(core.retained,retained)
                self.assertEqual((coordinator/"datasets/coordinator-data/artifacts"/artifact).read_bytes(),binary)
                # Force custody reconciliation again to exercise verification, not the existing-record fast path.
                for path in (host/"approvals/fixture-tx.sig",host/"releases"/(evidence_sha+".json"),host/"artifacts"/artifact):
                    original=path.read_bytes(); path.write_bytes(original+b"tamper"); core.retained=None
                    with self.assertRaises((ValueError,subprocess.CalledProcessError)):
                        reconcile_selected_baseline(core,coordinator,host,expected)
                    path.write_bytes(original)
                # Real fresh Core exercises the Rust lookup and operator object custody.
                repo=root/"repo"; repo.mkdir()
                subprocess.run(["git","-C",repo,"init","-qb","main"],check=True,capture_output=True)
                token="isolated-custody-control"
                process=subprocess.Popen([HUB,repo,root/"core-state"],stdout=subprocess.PIPE,text=True,
                    env=dict(os.environ,ASCIN_TOKEN=token,ASCIN_PORT="0"))
                try:
                    url=process.stdout.readline().strip()
                    real=Client(url,token)
                    self.assertEqual(reconcile_selected_baseline(real,coordinator,host,expected),record)
                    self.assertEqual(real.call("GET","/releases/fixture-release"),record)
                    self.assertEqual(reconcile_selected_baseline(real,coordinator,host,expected),record)
                    cached=coordinator/"datasets/coordinator-data/artifacts"/artifact
                    cached.unlink()
                    # An already trusted publication needs no second signature round trip.
                    with patch("native_receiver.subprocess.run", side_effect=AssertionError("reverified signature")):
                        self.assertEqual(reconcile_selected_baseline(real,coordinator,host,expected),record)
                    self.assertEqual(cached.read_bytes(),binary)
                    cached.write_bytes(b"conflicting artifact")
                    with self.assertRaisesRegex(ValueError,"installed file differs"):
                        reconcile_selected_baseline(real,coordinator,host,expected)
                    cached.write_bytes(binary)
                    changed={**journal,"selected":{**selected,"generation":3}}
                    write(host/"journal.json",changed)
                    with self.assertRaisesRegex(ValueError,"selected target"):
                        reconcile_selected_baseline(real,coordinator,host,expected)
                    write(host/"journal.json",journal)
                    # A selected dataset switch must receive its own artifact copy.
                    write(coordinator/"journal.json",{"selected":{"dataset_id":"next-data"},"pending":None})
                    self.assertEqual(reconcile_selected_baseline(real,coordinator,host,expected),record)
                    self.assertEqual((coordinator/"datasets/next-data/artifacts"/artifact).read_bytes(),binary)
                    def switch_during_copy(source,destination,checksum):
                        install_staged_file(source,destination,checksum)
                        write(coordinator/"journal.json",{"selected":{"dataset_id":"racing-data"},"pending":None})
                    with patch("native_receiver.install_staged_file",side_effect=switch_during_copy):
                        with self.assertRaisesRegex(TimeoutError,"selection changed"):
                            reconcile_selected_baseline(real,coordinator,host,expected)
                    object_id="release-base-"+sha(b"fixture-release")[:48]
                    retained=real.call("GET","/objects/"+object_id)
                    self.assertEqual(retained["owner"],"operator")
                    self.assertEqual(retained["revision"],1)
                    self.assertEqual(retained["fields"]["provenance"]["release_evidence_sha256"],evidence_sha)
                finally:
                    process.terminate(); process.wait(timeout=10); process.stdout.close()



if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
