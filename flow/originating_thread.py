"""Signed app-side enrollment and the owner scope notice contract."""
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
