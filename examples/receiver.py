"""One delivery cycle for the Linux test receiver. The local DB owns the sampling setting and outbox."""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
from urllib.request import Request, urlopen


def request(url, token, method, path, value=None):
    body = None if value is None else json.dumps(value).encode()
    req = Request(url + path, data=body, method=method,
                  headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urlopen(req, timeout=10) as reply:
        return None if reply.status==204 else json.load(reply)


def probe(repo, published):
    manifest = published["manifest"]
    encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    if digest != published["manifest_sha256"]:
        raise ValueError("manifest digest differs")
    members = manifest["members"]
    if [m["tool"] for m in members] != ["probe.produce.v1", "probe.consume.v1"]:
        raise ValueError("unexpected probe contracts")
    def run(member, entry, packet):
        oid = member["commit"]
        if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", oid):
            raise ValueError("invalid commit")
        # The enrolled source mirror supplies bytes. The manifest never selects a host directory.
        code = subprocess.check_output(["git", "--no-replace-objects", "-C", repo, "show",
                                        f"{oid}:examples/{entry}"], timeout=10)
        with tempfile.TemporaryDirectory(dir=repo.parent) as cwd:
            script = Path(cwd) / entry
            script.write_bytes(code)
            raw = subprocess.check_output([sys.executable, "-I", script], cwd=cwd, env={"PATH":os.defpath},
                                          input=json.dumps({"input":packet}).encode(), timeout=20)
        return json.loads(raw)
    produced = run(members[0], "set_producer.py", {"text":"set-validation"})
    return {"manifest_sha256": digest, "producer": produced,
            "consumer": run(members[1], "set_consumer.py", produced)}


def cycle(base, token, repo, database, defer=False):
    with closing(sqlite3.connect(database)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS setting(id INTEGER PRIMARY KEY CHECK(id=1), seconds INTEGER, applications INTEGER);
            CREATE TABLE IF NOT EXISTS deliveries(id TEXT PRIMARY KEY, attempt TEXT, outcome TEXT, acknowledged INTEGER);
        """)
        pending = db.execute("SELECT id,attempt,outcome FROM deliveries WHERE acknowledged=0 ORDER BY rowid LIMIT 1").fetchone()
        if pending is None:
            work = request(base, token, "POST", "/claim")
            if work is None:
                return
            with db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT attempt,outcome FROM deliveries WHERE id=?", [work["id"]]).fetchone()
                if row:
                    if row[0] != work["attempt"]:
                        raise ValueError("attempt differs from durable receiver record")
                    outcome = row[1]
                else:
                    try:
                        if work["tool"] == "receiver.interval.v1":
                            result = work["input"]
                            db.execute("INSERT INTO setting VALUES (1,?,1) ON CONFLICT(id) DO UPDATE SET "
                                       "seconds=excluded.seconds, applications=applications+1", [result["seconds"]])
                        elif work["tool"] == "toolset.confirm.v1":
                            result = probe(repo, work["set"])
                        else:
                            raise ValueError("unknown receiver contract")
                    except (ValueError, OSError, subprocess.SubprocessError) as error:
                        result = {"error":str(error)[:1024]}
                    outcome = json.dumps(result)
                    db.execute("INSERT INTO deliveries VALUES (?,?,?,0)", (work["id"],work["attempt"],outcome))
                pending = (work["id"],work["attempt"],outcome)
        if not defer:
            ident, attempt, outcome = pending
            ack = request(base, token, "PUT", "/outcomes/" + ident, {"attempt":attempt,"outcome":json.loads(outcome)})
            if ack["id"] != ident or ack["state"] not in ("succeeded","failed"):
                raise ValueError("invalid acknowledgment")
            with db:
                db.execute("UPDATE deliveries SET acknowledged=1 WHERE id=? AND attempt=?", [ident,attempt])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receiver_url")
    parser.add_argument("repository", type=Path)
    parser.add_argument("database", type=Path)
    parser.add_argument("--defer-delivery", action="store_true")
    args = parser.parse_args()
    cycle(args.receiver_url, os.environ["ASCIN_RECEIVER_TOKEN"], args.repository, args.database, args.defer_delivery)
