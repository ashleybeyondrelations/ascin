"""Verify evidence using the public, versioned Core receipt contract.

Pass the authenticated receipt returned by case.record.read.v1, or the inner
receipt returned by an authorized receipt.inspect.v1, not arbitrary user JSON.
Core authenticates the caller and enforces assignment/job/grant authorization;
this helper checks bindings, not permissions or receipt authenticity itself.
Expected references must come independently from the admitted test context.
"""
import json
import re


_RECORD_FIELDS = ("case", "section", "revision", "occurrence", "receipt",
                  "writer", "source_pin")
_EXPECTED_FIELDS = ("invocation", "assignment", "job", *_RECORD_FIELDS)


def _object(value, name):
    if not isinstance(value, dict):
        raise ValueError(f"{name}: missing or unsupported object")
    return value


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name}: missing or invalid string")
    return value


def _revision(value, name):
    # bool is a subclass of int, but is not a JSON integer revision.
    if type(value) is not int or value < 1:
        raise ValueError(f"{name}: missing or invalid revision")
    return value


def _digest(value, name):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{name}: missing or invalid SHA-256")
    return value


def _match(actual, expected, name):
    if actual != expected:
        raise ValueError(f"{name}: binding mismatch")


def verify_context_read(receipt, expected):
    """Return independently bound references from a successful context read.

    Required expected keys: invocation (read call ID), assignment (caller
    occurrence ID), job (job ID), case, section, revision, occurrence (record
    provenance), receipt (record-origin ID), writer and source_pin (the exact
    stored string). An independently known sha256 can optionally be checked.
    The digest is otherwise checked for shape only: Core hashes the stored
    record bytes, not a Python reserialization of the public content.

    Supports the versioned case record shape, not intake, evidence catalogs,
    or other read projections that omit provenance. Never modifies inputs.
    """
    receipt = _object(receipt, "receipt")
    expected = _object(expected, "expected bindings")
    bindings = {}
    for field in _EXPECTED_FIELDS:
        validate = _revision if field == "revision" else _text
        bindings[field] = validate(expected.get(field), f"expected.{field}")
    if "sha256" in expected:
        bindings["sha256"] = _digest(expected["sha256"], "expected.sha256")

    _match(receipt.get("tool"), "case.record.read.v1", "tool (unsupported contract)")
    _match(receipt.get("state"), "succeeded", "state (successful read required)")
    _match(receipt.get("id"), bindings["invocation"], "invocation")
    _match(receipt.get("caller"), "assignment:" + bindings["assignment"], "caller")
    job = _object(receipt.get("job"), "job")
    _match(job.get("id"), bindings["job"], "job.id")

    record = _object(receipt.get("result"), "result record")
    for field in _RECORD_FIELDS:
        validate = _revision if field == "revision" else _text
        actual = validate(record.get(field), f"result.{field}")
        _match(actual, bindings[field], f"result.{field}")

    if bindings["invocation"] == bindings["receipt"]:
        raise ValueError("receipt: read invocation is not the record-origin receipt")
    if "content" not in record:
        raise ValueError("result.content: missing record content")
    digest = _digest(record.get("sha256"), "result.sha256")
    if "sha256" in bindings:
        _match(digest, bindings["sha256"], "result.sha256")

    # Assignment snapshot source pins are serialized source-commit maps.
    # Check the public job pin as well, rather than relying on the record alone.
    try:
        pin = json.loads(bindings["source_pin"])
    except ValueError as error:
        raise ValueError("source_pin: invalid source-commit map") from error
    if not isinstance(pin, dict) or any(
        not isinstance(value, str) or not value for value in pin.values()
    ):
        raise ValueError("source_pin: invalid source-commit map")
    _match(_object(job.get("source_commits"), "job.source_commits"),
           pin, "job.source_commits / source_pin")

    return bindings
