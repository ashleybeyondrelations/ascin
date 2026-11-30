"""Execute a receiver-enrolled, read-only SQLite query with named input parameters."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time


def read(spec, arguments):
    # Only the receiver's local configuration names the database and SQL.
    uri = Path(spec["database"]).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 512 * 1024)
        deadline = time.monotonic() + 5
        db.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
        allowed = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION}
        db.set_authorizer(lambda action, *_: sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY)
        db.row_factory = sqlite3.Row
        rows = []
        size = 0
        for row in db.execute(spec["query"], arguments):
            item = dict(row)
            size += len(json.dumps(item).encode())
            if size > 512 * 1024 or len(rows) >= 4096:
                raise ValueError("query result exceeds receiver limit")
            rows.append(item)
        return {"rows": rows}
