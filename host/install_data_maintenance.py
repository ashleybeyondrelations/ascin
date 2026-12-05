"""Install periodic bounded data retirement for one nominated launcher host."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def quote(value):
    return '"' + str(value).replace('\\', '\\\\').replace('"', '\\"').replace('%', '%%') + '"'


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def durable(path, value):
    path = Path(path)
    fd, temporary = tempfile.mkstemp(prefix="."+path.name, dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(encoded(value)+b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def install(host, source, writers=(), *, backup_root=None, units=None, enable=True):
    """Install only Git-object code from the already selected approved release."""
    host, source = Path(host).resolve(strict=True), Path(source).resolve(strict=True)
    config = json.loads((host/"host.json").read_text())
    journal = json.loads((host/"journal.json").read_text())
    selected = journal["selected"]
    if Path(config["repository"]).resolve() != source or journal.get("pending") is not None or not selected or selected["schema_version"] < 48:
        raise ValueError("confirm the nominated schema48+ host and source release before installing utilities")
    evidence_sha = selected.get("release_evidence_sha256", selected["manifest_sha256"])
    evidence = host/"releases"/(evidence_sha+".json")
    if not evidence.exists():
        evidence = host/"releases"/(selected["manifest_sha256"]+".json")
    record = json.loads(evidence.read_text())
    sha = lambda value: hashlib.sha256(encoded(value)).hexdigest()
    if sha(record) != evidence_sha or sha(record["manifest"]) != selected["manifest_sha256"]:
        raise ValueError("selected release evidence differs from its journal")
    release_source = record["manifest"]["source"]
    if Path(release_source["repository"]).resolve() != source:
        raise ValueError("selected release source belongs to another repository")
    commit = release_source["commit"]
    if not isinstance(commit,str) or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}",commit):
        raise ValueError("selected release must pin a full Git commit")
    env = {key:value for key,value in os.environ.items() if not key.startswith("GIT_")}
    payload = subprocess.check_output(["git", "-c", "core.hooksPath=/dev/null", "-C", source,
        "show", commit+":host/runtime_data_bootstrap.py"], env=env, stderr=subprocess.PIPE, timeout=15)
    if len(payload) > 256*1024:
        raise ValueError("owner utility bootstrap exceeds its code budget")
    runtime = host/"runtime-data"
    runtime.mkdir(mode=0o700, exist_ok=True)
    if runtime.is_symlink() or runtime.stat().st_uid != os.getuid() or runtime.stat().st_mode & 0o077:
        raise ValueError("owner utility bootstrap directory must be private")
    bootstrap = runtime/"bootstrap.py"
    fd, temporary = tempfile.mkstemp(prefix=".bootstrap-", dir=runtime)
    with os.fdopen(fd, "wb") as stream:
        os.fchmod(stream.fileno(), 0o500)
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, bootstrap)
    durable(runtime/"bootstrap-install.json", {"version":1,"source_commit":commit,
        "bootstrap_sha256":hashlib.sha256(payload).hexdigest(), "selected_manifest_sha256":selected["manifest_sha256"]})
    subprocess.run(["openssl","pkeyutl","-sign","-rawin","-inkey",host/"keys/approval.pem",
        "-in",runtime/"bootstrap-install.json","-out",runtime/"bootstrap-install.sig"], check=True, capture_output=True, timeout=10)
    (runtime/"bootstrap-install.sig").chmod(0o600)
    previous_policy = runtime/"policy.json"
    if backup_root is None and previous_policy.exists():
        if previous_policy.is_symlink() or previous_policy.stat().st_mode & 0o077:
            raise ValueError("existing owner utility policy must be private")
        previous = json.loads(previous_policy.read_text())
        if (previous.get("version") != 1 or Path(previous["host"]).resolve() != host
                or Path(previous["repository"]).resolve() != source):
            raise ValueError("existing owner utility policy names another host or repository")
        backup_root = previous["backup_root"]
    backups = Path(backup_root).resolve() if backup_root else (source/".ascin/job-backups").resolve()
    durable(runtime/"policy.json", {"version":1,"host":str(host),"repository":str(source),
        "writers":list(writers),"backup_root":str(backups)})
    policy = host/"flow/job-retirement-policy.json"
    policy.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    durable(policy, {"version":1,"host":str(host),"source":str(source),"writers":list(writers),
        "backup_root":str(backups),"bootstrap":str(bootstrap)})
    # The installed bootstrap independently validates source, smoke evidence,
    # executable and package signatures before the timer can become enabled.
    staged = json.loads(subprocess.check_output([sys.executable,"-B","-s","-E",bootstrap,host,"--stage"],
        env={key:value for key,value in os.environ.items() if not key.startswith(("ASCIN_","PYTHON","GIT_"))},
        stderr=subprocess.PIPE, timeout=90))
    name = "ascin-data-maintenance-"+hashlib.sha256(str(host).encode()).hexdigest()[:16]
    directory = Path(units) if units else Path.home()/".config/systemd/user"
    directory.mkdir(parents=True, exist_ok=True)
    command = [sys.executable,"-B","-s","-E",bootstrap,host,"--automatic"]
    log = runtime/"maintenance.log"
    fd = os.open(log, os.O_WRONLY|os.O_CREAT|getattr(os,"O_NOFOLLOW",0), 0o600)
    os.fchmod(fd, 0o600)
    os.close(fd)
    (directory/(name+".service")).write_text(
        "[Unit]\nDescription=Verified Ascin owner data utilities\n[Service]\nType=oneshot\nUMask=0077\n"
        "TimeoutStartSec=1800\nStandardOutput=truncate:"+str(log)+"\nStandardError=inherit\nExecStart="+" ".join(map(quote,command))+"\n")
    (directory/(name+".timer")).write_text(
        "[Unit]\nDescription=Reconcile Ascin canceled job data\n[Timer]\nOnBootSec=5min\n"
        "OnUnitActiveSec=5min\nRandomizedDelaySec=30\n[Install]\nWantedBy=timers.target\n")
    if enable:
        subprocess.run(["systemctl","--user","daemon-reload"], check=True)
        subprocess.run(["systemctl","--user","enable","--now",name+".timer"], check=True)
    return {"timer":name+".timer","host":str(host),"bootstrap":str(bootstrap),**staged}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("host", type=Path)
    cli.add_argument("--source", type=Path, required=True)
    cli.add_argument("--writer", action="append", default=[])
    cli.add_argument("--backup-root", type=Path)
    args = cli.parse_args()
    print(json.dumps(install(args.host,args.source,args.writer,backup_root=args.backup_root)))


if __name__ == "__main__":
    main()
