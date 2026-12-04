"""Signed app-side enrollment and owner callback contracts."""
import base64
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile


RECEIVER = "flow-thread-relay"
SITE = "ascin-thread-relay"
DELIVERY = "flow-thread-delivery"
DISPOSABLE_SETUP = "disposable-callback"
JOB = "flow-originating-thread"
TOPIC = "flow.owner-scope-gate"
TOOL = "flow.owner-scope-notice.v1"
ACCEPTANCE_TOPIC = "flow.owner-test-acceptance"
ALLOWANCE_TOPIC = "flow.owner-allowance-pause"
ALLOWANCE_LABELS = {
    "provider-time": ("Provider time", "seconds"),
    "job-time": ("Job time", "seconds"),
    "job-token": ("Job tokens", "tokens"),
    "office-token": ("Daily office tokens", "tokens"),
    "unknown": ("Allowance", ""),
}
ACCEPTANCE_FIELDS = ("issue", "notice", "report", "outcome", "target", "artifact", "next_action")
BINDING_FIELDS = ("app_user", "host", "issue", "job", "owner", "thread")
ENROLLMENT_FIELDS = tuple(sorted((*BINDING_FIELDS, "signature")))


def core_reference(value):
    return isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9-]{1,64}", value) is not None


def signed_bytes(binding):
    for field in BINDING_FIELDS:
        value = binding.get(field)
        if not isinstance(value, str) or not value.strip() or len(value.encode()) > 512:
            raise ValueError("invalid originating-thread enrollment")
    for field in ("issue", "job", "owner"):
        if not core_reference(binding[field]):
            raise ValueError("invalid Core reference in originating-thread enrollment")
    text = json.dumps(binding, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return b"ascin.originating-thread.v1\n" + text.encode()


def sign_enrollment(binding, private_key):
    signature = subprocess.run(
        ["openssl", "dgst", "-sha256", "-sign", str(private_key)],
        input=signed_bytes(binding), capture_output=True, check=True, timeout=5,
    ).stdout
    return {**binding, "signature": base64.b64encode(signature).decode("ascii")}


def verify_enrollment(enrollment, public_key):
    if not isinstance(enrollment, dict) or set(enrollment) != set(ENROLLMENT_FIELDS):
        raise ValueError("invalid originating-thread enrollment")
    binding = {field: enrollment[field] for field in BINDING_FIELDS}
    data = signed_bytes(binding)
    signature = enrollment["signature"]
    if not isinstance(signature, str) or len(signature) > 1024:
        raise ValueError("invalid originating-thread signature")
    signature = base64.b64decode(signature, validate=True)
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "signature"
        path.write_bytes(signature)
        checked = subprocess.run(
            ["openssl", "dgst", "-sha256", "-verify", str(public_key), "-signature", str(path)],
            input=data, capture_output=True, timeout=5,
        )
    if checked.returncode != 0:
        raise ValueError("invalid originating-thread signature")
    return binding


def packet_id(issue, gate):
    key = json.dumps([issue, gate], separators=(",", ":")).encode()
    return "scope-gate-" + hashlib.sha256(key).hexdigest()[:40]


def acceptance_packet_id(issue, report):
    key = json.dumps([issue, report], separators=(",", ":")).encode()
    return "test-acceptance-" + hashlib.sha256(key).hexdigest()[:40]


def allowance_packet_id(issue, assignment, pause):
    key = json.dumps([issue, assignment, pause], separators=(",", ":")).encode()
    return "allowance-" + hashlib.sha256(key).hexdigest()[:40]


def allowance_decisions(assignment, pause):
    body = {} if pause.startswith("legacy-") else {"pause":pause}
    return {
        "Continue": {"method":"PUT", "path":f"/assignments/{assignment}/continue/{pause}"},
        "Cancel": {"method":"PUT", "path":f"/invocations/{assignment}/cancel", "body":body},
    }


def allowance_notice(notice):
    allowance = notice["allowance"]
    assignment, pause, kind, detail = (allowance[key] for key in ("assignment", "id", "kind", "detail"))
    if (set(notice) != {"issue", "notice", "role", "allowance", "enrollment"}
            or not core_reference(assignment) or not core_reference(pause)
            or kind not in ALLOWANCE_LABELS or not isinstance(detail, str)
            or not isinstance(notice["role"], str) or not notice["role"]
            or notice["notice"] != allowance_packet_id(notice["issue"], assignment, pause)
            or allowance["decisions"] != allowance_decisions(assignment, pause)):
        raise ValueError("invalid owner allowance notice")
    for field in ("usage", "limit"):
        if field in allowance and (type(allowance[field]) is not int or allowance[field] < 0):
            raise ValueError("invalid recorded allowance quantity")
    if "reopens_at" in allowance and (kind != "office-token"
            or not isinstance(allowance["reopens_at"], str)
            or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T00:00:00Z", allowance["reopens_at"])):
        raise ValueError("invalid daily allowance reopen time")
    return allowance


def scope_notice_reference(notice):
    gate = notice.get("gate")
    if (notice.keys() - {"enrollment", "evidence"} != {"issue", "notice", "gate", "role", "question", "decisions"}
            or not core_reference(gate) or notice["notice"] != packet_id(notice["issue"], gate)):
        raise ValueError("invalid owner scope notice")
    return gate
