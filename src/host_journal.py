"""Durable JSON records and a maintenance lock for the Linux host launcher."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import tempfile


def read_json(path: Path) -> dict:
    """Read a JSON object, rejecting other top-level JSON values."""
    with path.open(encoding="utf-8") as stream:
        record = json.load(stream)
    if not isinstance(record, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return record


def durable_json(path: Path, record: dict) -> None:
    """Replace a record durably; the protected parent directory must exist.

    An error after replacement can leave the new record visible without
    confirmed directory durability. Callers must propagate that uncertainty.
    """
    fd, name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary = Path(name)
    try:
        try:
            os.fchmod(fd, 0o600)
            with open(fd, "w", encoding="utf-8", closefd=False) as stream:
                json.dump(record, stream)
                stream.write("\n")
                stream.flush()
                os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(temporary, path)
        temporary = None
        directory_fd = os.open(
            path.parent, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_CLOEXEC", 0)
        )
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


@contextmanager
def maintenance_lock(path: Path):
    """Hold a nonblocking exclusive lock; never unlink the persistent file.

    Contention raises BlockingIOError. The host state directory must already
    exist and be independently protected.
    """
    flags = os.O_RDWR | os.O_CREAT
    flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(path, flags, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.fchmod(fd, 0o600)
        yield
    finally:
        os.close(fd)
