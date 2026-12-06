"""Use the same registered action from direct, worker and batch callers."""
import hashlib
from ascin_flow import digest
import time


class RehearsalPending(TimeoutError):
    """Keep the same receiver attempt while a registered operation is running."""


_last_call = 0.0


def call(core, *arguments):
    global _last_call
    time.sleep(max(0, 1.1 - (time.monotonic() - _last_call)))
    try:
        return core.call(*arguments)
    finally:
        _last_call = time.monotonic()


def rehearse(core, build, binding, ident, request, *, job, source=None):
    if (set(request) != {"id", "operation", "program", "arguments"}
            or request["operation"] != "rehearsal" or not isinstance(request["program"], str)
            or not 0 < len(request["program"].encode()) <= 65536
            or not isinstance(request["arguments"], dict)):
        raise ValueError("rehearsal requires reviewed Python source and an arguments object")
    # Stable identities survive an acceptance-program restart or an observation timeout.
    run = "rehearsal-" + digest([binding, ident])[:36]
    sha = hashlib.sha256(request["program"].encode()).hexdigest()
    program = call(core, "PUT", "/invocations/" + run + "-code", {
        "job":job, "tool":"artifact.put.v1", "input":{"content":request["program"], "sha256":sha}})
    if program["state"] in ("queued", "running"):
        raise RehearsalPending("Waiting for the registered rehearsal program artifact.")
    if program["state"] != "succeeded":
        raise ValueError("rehearsal program artifact failed")
    result = call(core, "PUT", "/invocations/" + run, {"job":job, "tool":"case.rehearse.v1",
        "input":{"program":program["result"], "build":build,
                 "arguments":{"binding":binding, "values":request["arguments"]}}})
    if result["state"] in ("queued", "running"):
        raise RehearsalPending("Waiting for the same registered full-stack rehearsal: " + run)
    if result["state"] != "succeeded":
        raise ValueError("Registered rehearsal failed: " + (result.get("detail") or result["state"]))
    # The Core action binds the exact retained executable and source. The parent
    # inbox retains this real invocation together with the reviewed utility call.
    target = binding["target"]
    if (result["result"]["artifact_sha256"] != target["artifact_sha256"]
            or source is not None and result["result"]["commit"] != source):
        raise ValueError("rehearsal executable differs from the accepted batch target")
    return {"receipt":result["id"], **result["result"]}
