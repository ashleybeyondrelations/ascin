"""Receiver worker for the registered https-monitor.v1 protocol."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import ssl
import time
from urllib.parse import urlsplit
from urllib.request import build_opener, HTTPSHandler, HTTPRedirectHandler, Request
from receiver import request
from sqlite_source import read as sqlite_read


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def target(spec, credentials, method, path, payload=None):
    endpoint = spec["endpoint"].rstrip("/")
    site = urlsplit(endpoint)
    credential = credentials[spec["credential_ref"]]
    if site.scheme != "https" or site.netloc != credential["authority"]:
        raise ValueError("credential is not enrolled for this HTTPS authority")
    if "health_query" in credential:
        if method != "GET" or path != "/health":
            raise ValueError("operation unavailable on this database receiver")
        rows=sqlite_read(credential["health_query"],{})["rows"]
        if len(rows)!=1 or not isinstance(rows[0].get("site_id"),str):
            raise ValueError("database health query must identify its site")
        return rows[0]
    trust = ssl.create_default_context(cafile=credential.get("ca"))
    client = build_opener(NoRedirect(), HTTPSHandler(context=trust))
    req = Request(endpoint + path, method=method, headers={
        "Authorization": "Bearer " + credential["token"], "Content-Type": "application/json"},
        data=None if payload is None else json.dumps(payload).encode())
    with client.open(req, timeout=10) as response:
        data=response.read(1024*1024+1)
        if len(data)>1024*1024:
            raise ValueError("monitor response too large")
        result=json.loads(data)
        if not isinstance(result,dict):
            raise ValueError("monitor response must be an object")
        return result


def check(base, token, credentials):
    for row in request(base,token,"GET","/connectors"):
        if row["revoked"]:
            continue
        try:
            result=target(row["spec"], credentials, "GET", "/health")
            evidence={"connected":True,"reported_site":result.get("site_id")}
        except (OSError, ValueError, KeyError, sqlite3.Error):
            evidence={"connected":False,"reported_site":None}
        request(base,token,"PUT",f"/connectors/{row['revision']}/health",evidence)


def cycle(base, token, credentials, database, defer=False):
    with closing(sqlite3.connect(database)) as db:
        db.execute("CREATE TABLE IF NOT EXISTS outcomes(id TEXT PRIMARY KEY,attempt TEXT,outcome TEXT,acked INTEGER)")
        pending=db.execute("SELECT id,attempt,outcome FROM outcomes WHERE acked=0 ORDER BY rowid LIMIT 1").fetchone()
        if pending is None:
            work=request(base,token,"POST","/claim")
            if not work:
                return
            ident,attempt=work["id"],work["attempt"]
            saved=db.execute("SELECT attempt,outcome FROM outcomes WHERE id=?",[ident]).fetchone()
            if saved:
                if saved[0]!=attempt:
                    raise ValueError("attempt differs from saved result")
                pending=ident,*saved
            else:
                spec=work["binding"]["spec"]
                health=target(spec,credentials,"GET","/health")
                expected=spec["expected_site"]
                if expected is not None and health.get("site_id") not in (None,expected):
                    outcome={"error":"target identity changed"}
                elif work["tool"]=="monitor.health.v1":
                    outcome=health
                elif work["tool"]=="monitor.interval.v1" and "health_query" in credentials[spec["credential_ref"]]:
                    outcome={"error":"no interval command enrolled for this database"}
                elif work["tool"]=="monitor.interval.v1":
                    # The target commits the command ID and outcome with the setting in one transaction.
                    outcome=target(spec,credentials,"PUT","/commands/"+ident,{"attempt":attempt,"expected_site":expected,**work["input"]})
                elif work["tool"] in credentials[spec["credential_ref"]].get("queries",{}):
                    query=credentials[spec["credential_ref"]]["queries"][work["tool"]]
                    try:
                        outcome=sqlite_read(query,work["input"])
                    except (sqlite3.Error, ValueError, TypeError):
                        outcome={"error":"enrolled database query failed"}
                else:
                    path=credentials[spec["credential_ref"]].get("reads",{}).get(work["tool"])
                    if not isinstance(path,str) or not path.startswith("/") or any(
                            part in ("",".","..") for part in path[1:].split("/")) or any(
                            c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/-._" for c in path):
                        outcome={"error":"receiver has no enrolled read path for this tool"}
                    else:
                        outcome=target(spec,credentials,"GET",path)
                pending=ident,attempt,json.dumps(outcome)
                with db:
                    db.execute("INSERT INTO outcomes VALUES(?,?,?,0)",pending)
        if not defer:
            ident,attempt,raw=pending
            ack=request(base,token,"PUT","/outcomes/"+ident,{"attempt":attempt,"outcome":json.loads(raw)})
            if ack["id"]!=ident or ack["state"] not in ("succeeded","failed"):
                raise ValueError("invalid outcome acknowledgement")
            with db:
                db.execute("UPDATE outcomes SET acked=1 WHERE id=? AND attempt=?",[ident,attempt])


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("receiver_url")
    cli.add_argument("credentials",type=Path)
    cli.add_argument("journal",type=Path)
    cli.add_argument("--once",action="store_true")
    args=cli.parse_args()
    token=os.environ["ASCIN_RECEIVER_TOKEN"]
    next_check=0
    while True:
        credentials=json.loads(args.credentials.read_text())
        if time.monotonic()>=next_check:
            check(args.receiver_url,token,credentials)
            next_check=time.monotonic()+30
        cycle(args.receiver_url,token,credentials,args.journal)
        if args.once:
            break
        time.sleep(.2)
