"""Control one Ascin service's process group inside a private disposable container."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from runtime_install import atomic_record, read


class ContainerService:
    def __init__(self, state, unit, command):
        self.unit = unit
        self.command = command
        self.state = state
        self.state.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.record = self.state / "process.json"

    @contextmanager
    def locked(self):
        with (self.state / "process.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    @staticmethod
    def process(pid):
        try:
            stat = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError):
            return None
        return {"state":stat[0], "group":int(stat[2]), "started":int(stat[19])}

    def pid(self):
        if not self.record.is_file():
            return 0
        saved = read(self.record)
        active = self.process(saved["pid"])
        if active and active["state"] != "Z" and active["started"] == saved["started"]:
            return saved["pid"]
        return 0

    def start(self):
        with self.locked():
            if self.pid():
                return
            if self.record.exists():
                self._stop()
            reader, writer = os.pipe()
            # An interrupted controller closes the pipe. No executable starts
            # until the process identity is durably registered.
            gate = ("import os,sys; fd=int(sys.argv[1]); allowed=os.read(fd,1); "
                    "os.close(fd); allowed==b'1' and os.execv(sys.argv[2],sys.argv[2:])")
            try:
                with (self.state / "service.log").open("ab") as log:
                    child = subprocess.Popen(
                        [sys.executable, "-IB", "-c", gate, str(reader), *self.command],
                        stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                        start_new_session=True, pass_fds=(reader,))
                status = self.process(child.pid)
                if not status or status["state"] == "Z" or status["group"] != child.pid:
                    raise RuntimeError(f"{self.unit} exited before it became observable")
                atomic_record(self.record, {"pid":child.pid, "started":status["started"]}, private=True)
                os.write(writer, b"1")
            finally:
                os.close(reader)
                os.close(writer)

    def _members(self, saved):
        active = self.process(saved["pid"])
        if active and active["started"] != saved["started"]:
            return False
        for path in Path("/proc").iterdir():
            if path.name.isdecimal():
                member = self.process(path.name)
                if member and member["group"] == saved["pid"] and member["state"] != "Z":
                    return True
        return False

    def _stop(self):
        if not self.record.is_file():
            return
        saved = read(self.record)
        for sig, seconds in ((signal.SIGTERM, 10), (signal.SIGKILL, 5)):
            if not self._members(saved):
                break
            try:
                os.killpg(saved["pid"], sig)
            except ProcessLookupError:
                break
            until = time.monotonic() + seconds
            while self._members(saved) and time.monotonic() < until:
                time.sleep(.05)
        if self._members(saved):
            raise TimeoutError(f"{self.unit} did not stop")
        self.record.unlink()

    def stop(self):
        with self.locked():
            self._stop()

    def restart(self):
        # The signed activation/installer already holds its transaction lock.
        self.stop()
        self.start()
