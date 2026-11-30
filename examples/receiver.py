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


def pointer(value, path):
    for field in path.split("/")[1:]:
        field = field.replace("~1", "/").replace("~0", "~")
        value = value[int(field) if isinstance(value, list) else field]
    return value


def run_entry(repo, member, packet):
    oid, entry = member["commit"], member["entry"]
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", oid):
        raise ValueError("invalid Git revision")
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*(/[A-Za-z0-9_-][A-Za-z0-9_.-]*)*\.py", entry):
        raise ValueError("invalid enrolled Python entry")
    code = subprocess.check_output(["git", "--no-replace-objects", "-C", repo, "show", f"{oid}:{entry}"], stderr=subprocess.PIPE, timeout=10)
    runner = Path(__file__).resolve().parents[1] / "src/python_worker.py"
    with tempfile.TemporaryDirectory() as directory:
        script = Path(directory) / "tool.py"
        script.write_bytes(code)
        raw = subprocess.check_output([sys.executable, "-IB", runner, script], env={"PATH":os.defpath},
                                     input=json.dumps({**packet, "commit":oid}).encode(), timeout=20)
    return json.loads(raw)


def installed_member(repo, database, name, tool, packet):
    with closing(sqlite3.connect(database.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        row = db.execute("SELECT members FROM named_sets WHERE name=?", [name]).fetchone()
    members = json.loads(row[0]) if row else {}
    if tool not in members:
        raise ValueError("tool is outside the installed set")
    return run_entry(repo, members[tool], packet)


def install_named(db, repo, plan):
    manifest, checksum = plan["manifest"], plan["manifest_sha256"]
    raw = json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    if hashlib.sha256(raw).hexdigest() != checksum:
        raise ValueError("named manifest digest differs")
    generation, name = plan["generation"], manifest["name"]
    prior = db.execute("SELECT generation FROM named_sets WHERE name=?", [name]).fetchone()
    if prior and prior[0] >= generation:
        raise ValueError("receiver already installed this or a later generation")
    outputs, observed, installed = {}, {}, {}
    for member, recipe in zip(manifest["members"], plan["recipes"], strict=True):
        if member["revision"] != recipe["revision"]:
            raise ValueError("revision differs from published member")
        inputs = dict(recipe["input"])
        for field, link in member["inputs"].items():
            inputs[field] = pointer(outputs[link["tool"]], link["pointer"])
        tool = recipe["tool"]
        descriptor = {key:recipe[key] for key in ("revision","commit","entry")}
        actual = run_entry(repo, descriptor, {"input":inputs,"artifacts":recipe["artifacts"],"sources":{}})
        if json.dumps(actual,sort_keys=True) != json.dumps(json.loads(recipe["expected_json"]),sort_keys=True):
            raise ValueError("owner check failed for " + tool)
        outputs[tool] = actual
        observed[member["revision"]] = hashlib.sha256(recipe["expected_json"].encode()).hexdigest()
        installed[tool] = descriptor
    for commit in {m["commit"] for m in installed.values()}:
        subprocess.run(["git","--no-replace-objects","-C",repo,"update-ref","refs/ascin/pins/"+commit,commit],
                       check=True,timeout=10)
    db.execute("INSERT INTO named_sets VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
               "generation=excluded.generation, publication=excluded.publication, digest=excluded.digest, members=excluded.members",
               (name,generation,plan["tool_set"],checksum,json.dumps(installed)))
    return {"generation":generation,"tool_set":plan["tool_set"],"manifest_sha256":checksum,"checked_sha256":observed}


def cycle(base, token, repo, database, defer=False):
    with closing(sqlite3.connect(database)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS named_sets(name TEXT PRIMARY KEY, generation INTEGER NOT NULL, publication TEXT NOT NULL, digest TEXT NOT NULL, members TEXT NOT NULL);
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
                        elif work["tool"] == "toolset.confirm.v2":
                            result = install_named(db, repo, work["set"])
                        elif work["tool"] == "toolset.confirm.v1":
                            result = probe(repo, work["set"])
                        else:
                            raise ValueError("unknown receiver contract")
                    except (KeyError, IndexError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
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
    parser.add_argument("--run-member", nargs=2, metavar=("SET","TOOL"), help="run a confirmed member with its JSON request from stdin")
    args = parser.parse_args()
    if args.run_member:
        print(json.dumps(installed_member(args.repository,args.database,*args.run_member,json.load(sys.stdin))))
        sys.exit(0)
    cycle(args.receiver_url, os.environ["ASCIN_RECEIVER_TOKEN"], args.repository, args.database, args.defer_delivery)
