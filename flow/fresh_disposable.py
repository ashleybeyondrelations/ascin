"""Reserve an isolated, launcher-managed disposable target for a reviewed case."""
from contextlib import closing
import fcntl
import hashlib
from pathlib import Path
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tempfile

from runtime_install import atomic_record, digest, encode, read


class Pool:
    def __init__(self, config, template, production, repository):
        self.root = Path(config["root"]).resolve(strict=True)
        self.key = Path(config["approval_key"]).resolve(strict=True)
        self.ports = config["ports"]
        self.utility_enrollment = config.get("utility_enrollment",False)
        self.template, self.repository = template, repository
        if (any(self.root == host or self.root.is_relative_to(host) or host.is_relative_to(self.root)
                for host in (template,production))
                or not isinstance(self.ports,list) or not 1 <= len(self.ports) <= 32
                or any(type(port) is not int or not 1024 <= port <= 65535 for port in self.ports)
                or len(set(self.ports)) != len(self.ports) or type(self.utility_enrollment) is not bool):
            raise ValueError("fresh disposable pool needs separate storage and explicit loopback ports")
        self.public = subprocess.check_output(["openssl","pkey","-in",self.key,"-pubout"],timeout=5)
        if (production/"approval.pub").read_bytes() == self.public:
            raise ValueError("fresh disposable targets need a disposable-only approval key")

    def reserve(self, issue, publication):
        slot = "case-" + digest(encode([issue,publication]))[:36]
        host = self.root/slot
        with (self.root/"pool.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            if host.exists():
                prior = read(host/"reservation.json")
                if prior["issue"] != issue or prior["publication"] != publication:
                    raise ValueError("disposable reservation belongs to a different case or build")
                return host
            used = {read(path)["port"] for path in self.root.glob("case-*/host.json")}
            for port in self.ports:
                if port in used:
                    continue
                with socket.socket() as probe:
                    try:
                        probe.bind(("127.0.0.1",port))
                    except OSError:
                        continue
                break
            else:
                raise TimeoutError("all enrolled fresh disposable slots are occupied")
            unit = subprocess.check_output(["systemd-escape","--path","--template=ascin-hub@.service",host],
                                           text=True,timeout=5).strip()
            with tempfile.TemporaryDirectory(dir=self.root) as temporary:
                work = Path(temporary)/"target"
                work.mkdir()
                for entry in ("approvals","artifacts","datasets","releases","launchers"):
                    (work/entry).mkdir()
                shutil.copytree(self.template/"bootstrap",work/"bootstrap")
                (work/"approval.pub").write_bytes(self.public)
                (work/"service.token").write_text(secrets.token_hex(32))
                atomic_record(work/"host.json",{"host_id":slot,"hub_id":slot,"repository":str(self.repository),
                                                "port":port,"unit":unit})
                atomic_record(work/"reservation.json",{"issue":issue,"publication":publication,"slot":slot})
                work.rename(host)
        return host

    def stage_launcher(self, host, launcher):
        if not re.fullmatch(r"[a-f0-9]{64}",launcher):
            raise ValueError("fresh target needs a confirmed launcher digest")
        selection = host/"launcher-selection.json"
        if selection.exists():
            if read(selection)["default"] != launcher:
                raise ValueError("fresh target has a different launcher.")
            return
        target = host/"launchers"/launcher
        if not target.exists():
            with tempfile.TemporaryDirectory(dir=target.parent) as temporary:
                copied = Path(temporary)/"copy"
                shutil.copytree(self.template/"launchers"/launcher,copied)
                copied.rename(target)
        atomic_record(selection,{"version":1,"default":launcher,"generation":0,"pending":None,"trials":{}})

    def initialize(self, host, artifact, schema):
        dataset = host/"datasets"/"fresh"
        if not dataset.exists():
            with tempfile.TemporaryDirectory(dir=dataset.parent) as temporary:
                staged = Path(temporary)
                subprocess.run(["/usr/bin/bwrap","--unshare-all","--die-with-parent","--new-session",
                    "--ro-bind","/usr","/usr","--symlink","usr/lib","/lib","--symlink","usr/lib64","/lib64",
                    "--proc","/proc","--dev","/dev","--ro-bind",self.repository,self.repository,
                    "--bind",staged,"/dataset","--ro-bind",host/"artifacts"/artifact,"/candidate",
                    "--chdir","/dataset","/candidate","initialize-disposable",self.repository,"/dataset"],
                    check=True,capture_output=True,timeout=35,env={"PATH":"/usr/bin:/bin"})
                atomic_record(staged/"dataset.json",{"hub_id":host.name,"dataset_id":"fresh"})
                staged.rename(dataset)
        database = dataset/"coordination.sqlite"
        with closing(sqlite3.connect(database.as_uri()+"?mode=ro",uri=True)) as db:
            if db.execute("PRAGMA user_version").fetchone() != (schema,):
                raise ValueError("fresh dataset schema does not match the reviewed executable")
        with database.open("rb") as stream:
            return hashlib.file_digest(stream,"sha256").hexdigest()

    def release(self, issue, publication):
        slot = "case-" + digest(encode([issue,publication]))[:36]
        host = self.root/slot
        with (self.root/"pool.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            if not host.exists():
                return
            prior = read(host/"reservation.json")
            config = read(host/"host.json")
            if (prior["issue"],prior["publication"],config["host_id"]) != (issue,publication,slot):
                raise ValueError("release requires the exact disposable reservation")
            subprocess.run(["systemctl","--user","--no-ask-password","stop",config["unit"]],
                           check=True,timeout=30)
            shutil.rmtree(host)
