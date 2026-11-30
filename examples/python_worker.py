"""Run one pure-Python worker slot and reconnect to its durable claim."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from urllib.error import HTTPError

from receiver import request


def cycle(url, token, directory, revisions):
    directory.mkdir(parents=True, exist_ok=True)
    pending=directory/"claim.json"

    def save(record):
        temporary=directory/"pending.tmp"
        with temporary.open("w") as stream:
            json.dump(record,stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary,pending)

    request(url,token,"PUT","/presence",{"revisions":revisions})
    if pending.exists():
        record=json.loads(pending.read_text())
    else:
        record={"id":secrets.token_hex(16)}
        save(record)
    ident=record["id"]
    try:
        if "outcome" not in record:
            claim=request(url,token,"PUT","/claims/"+ident)
            if claim is None:
                return
            revision=claim["revision"]
            code=directory/(hashlib.sha256(revision.encode()).hexdigest()+".py")
            metadata=code.with_suffix(".json")
            if metadata.exists():
                info=json.loads(metadata.read_text())
            else:
                info=request(url,token,"GET","/revisions/"+revision)
                code.write_text(info.pop("code"))
                metadata.write_text(json.dumps(info))
            if info["revision"]!=revision or hashlib.sha256(code.read_bytes()).hexdigest()!=info["sha256"]:
                raise ValueError("cached tool differs from registered revision")
            payload={**claim["request"],"commit":info["commit"]}
            result=subprocess.run([sys.executable,"-IB",Path(__file__).resolve().parents[1]/"src/python_worker.py",code],
                                  input=json.dumps(payload),text=True,capture_output=True,timeout=20)
            record["outcome"]=({"result":json.loads(result.stdout)} if result.returncode==0
                               else {"error":result.stderr[:4096] or "worker failed"})
            save(record)
        request(url,token,"PUT","/outcomes/"+ident,record["outcome"])
    except HTTPError as e:
        if e.code!=409:
            raise
        # The hub ended the lease. A pure computation can be claimed again.
    pending.unlink()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worker_url");parser.add_argument("slot_directory",type=Path)
    parser.add_argument("revision",nargs="+");parser.add_argument("--once",action="store_true")
    args=parser.parse_args()
    while True:
        cycle(args.worker_url,os.environ["ASCIN_WORKER_TOKEN"],args.slot_directory,args.revision)
        if args.once: break
        time.sleep(.25)
