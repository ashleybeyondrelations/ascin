"""SQLite backup and historical continuity checks for offline migration rehearsals.

The caller owns staging, migration, artifact/Git verification and rollback. No
helper starts coordination or permits a running invocation to change state.
"""

from contextlib import closing
import json
from pathlib import Path
import sqlite3


# Queries and identities are fixed; none comes from a database or caller.
# The version is when a category first became part of the coordination schema.
_CATEGORIES = (
    ("workspace", "SELECT * FROM workspace ORDER BY path", ("path",), 0),
    ("jobs", "SELECT * FROM jobs ORDER BY id", ("id",), 1),
    (
        "job_source_commits",
        "SELECT * FROM job_source_commits ORDER BY job, role",
        ("job", "role"),
        2,
    ),
    ("calls", "SELECT * FROM calls ORDER BY id", ("id",), 0),
    (
        "assignments",
        "SELECT * FROM assignments ORDER BY invocation",
        ("invocation",),
        4,
    ),
    (
        "assignment_calls",
        "SELECT * FROM assignment_calls ORDER BY invocation",
        ("invocation",),
        4,
    ),
    ("tool_revisions", "SELECT * FROM tool_revisions ORDER BY id", ("id",), 8),
    ("tool_revision_validations", "SELECT * FROM tool_revision_validations ORDER BY invocation", ("invocation",), 8),
    ("tool_bindings", "SELECT * FROM tool_bindings ORDER BY receiver,tool", ("receiver", "tool"), 8),
    ("tool_sets", "SELECT * FROM tool_sets ORDER BY id", ("id",), 9),
    ("receiver_credentials", "SELECT * FROM receiver_credentials ORDER BY receiver", ("receiver",), 11),
    ("receiver_attempts", "SELECT * FROM receiver_attempts ORDER BY invocation", ("invocation",), 11),
    ("retirement_policy", "SELECT * FROM retirement_policy ORDER BY singleton", ("singleton",), 11),
    ("retirement", "SELECT * FROM retirement ORDER BY publication", ("publication",), 11),
    ("role_completion", "SELECT * FROM role_completion ORDER BY role", ("role",), 11),
    ("tool_set_validations", "SELECT * FROM tool_set_validations ORDER BY invocation", ("invocation",), 9),
    ("tool_set_bindings", "SELECT * FROM tool_set_bindings ORDER BY receiver", ("receiver",), 9),
    ("tool_set_dependencies", "SELECT * FROM tool_set_dependencies ORDER BY parent", ("parent",), 9),
)


def _readonly(database: Path) -> sqlite3.Connection:
    # Do not use immutable=1: committed pages may still be in the live WAL.
    return sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)


def backup_database(source: Path, destination: Path) -> None:
    """Take a consistent, WAL-aware backup into a new destination file.

    The parent directory must exist. Refuse to overwrite an existing file.
    Connections are closed even if SQLite reports an error.
    """
    with closing(_readonly(source)) as original:
        destination.touch(exist_ok=False)
        try:
            with closing(sqlite3.connect(destination)) as snapshot:
                original.backup(snapshot)
        except BaseException:
            destination.unlink()
            raise


def _release_references(value, commits: set, artifacts: set) -> None:
    """Walk a successful publication result, collecting only known references."""
    if isinstance(value, dict):
        for key, item in value.items():
            if key == "artifact_sha256" and isinstance(item, str):
                artifacts.add(item)
            elif key == "source" and isinstance(item, dict):
                commit = item.get("commit")
                if isinstance(commit, str):
                    commits.add(commit)
            _release_references(item, commits, artifacts)
    elif isinstance(value, list):
        for item in value:
            _release_references(item, commits, artifacts)


def snapshot_inventory(database: Path) -> dict:
    """Return a plain dict of schema version, records and external references.

    Records contain the actual columns present in each schema, including raw
    input/result JSON and assignment settings/session evidence. Missing tables
    are optional only before the migration that introduced them. The read
    transaction keeps all categories at the same SQLite snapshot.

    retained_git_commits and artifact_sha256s are sorted, deduplicated reference
    lists for the caller to verify; this helper does not access those objects.
    """
    with closing(_readonly(database)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("BEGIN")
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_schema WHERE type='table'"
            )
        }
        records = {}
        for category, query, identity, introduced in _CATEGORIES:
            if category not in tables:
                if version >= introduced:
                    raise ValueError(
                        f"schema {version} is missing required table {category}"
                    )
                records[category] = []
            else:
                records[category] = [
                    dict(row) for row in connection.execute(query)
                ]

    commits = {row["commit_id"] for group in ("job_source_commits", "tool_revisions") for row in records[group]}
    artifacts = {
        row["artifact_sha256"]
        for row in records["calls"]
        if row["artifact_sha256"] is not None
    }
    for row in records["calls"]:
        if row["state"] != "succeeded" or row.get("result") is None:
            continue
        if row["tool"] == "source.apply.v1":
            # Candidates are retained Git objects, even without a later job pin.
            result = json.loads(row["result"])
            for field in ("base", "commit"):
                commit = result.get(field)
                if isinstance(commit, str):
                    commits.add(commit)
        elif row["tool"] == "release.publish.v1":
            # Publication stores the executable digest inside its manifest,
            # independently of the call's artifact_sha256 column.
            _release_references(json.loads(row["result"]), commits, artifacts)

    return {
        "schema_version": version,
        "records": records,
        "retained_git_commits": sorted(commits),
        "artifact_sha256s": sorted(artifacts),
    }


def _index(rows: list, identity: tuple, category: str) -> dict:
    indexed = {}
    for row in rows:
        key = tuple(row[column] for column in identity)
        if key in indexed:
            raise ValueError(f"duplicate historical identity in {category}: {key!r}")
        indexed[key] = row
    return indexed


def verify_continuity(before: dict, after: dict) -> None:
    """Raise ValueError if any historical record or reference was lost/changed.

    Schema versions may differ and new rows/columns are allowed. Every column
    recorded before migration must still exist and match exactly, including
    NULLs, queued inputs, result text and running invocation state. Columns
    introduced by an additive migration have no historical value to compare.
    """
    for category, query, identity, introduced in _CATEGORIES:
        old_rows = _index(before["records"][category], identity, category)
        new_rows = _index(after["records"][category], identity, category)
        for key, old in old_rows.items():
            if key not in new_rows:
                raise ValueError(f"missing historical record in {category}: {key!r}")
            new = new_rows[key]
            missing_columns = old.keys() - new.keys()
            if missing_columns:
                raise ValueError(
                    f"missing historical columns in {category}: "
                    f"{sorted(missing_columns)!r}"
                )
            # Explicitly project the shared columns, rather than comparing whole
            # rows: an additive migration can give the new row extra fields.
            shared_columns = old.keys() & new.keys()
            for column in sorted(shared_columns):
                if old[column] != new[column]:
                    raise ValueError(
                        f"changed historical record in {category}: "
                        f"{key!r}, column {column}"
                    )

    for field in ("retained_git_commits", "artifact_sha256s"):
        missing = set(before[field]) - set(after[field])
        if missing:
            raise ValueError(f"lost {field}: {sorted(missing)!r}")
