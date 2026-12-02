#!/usr/bin/env python3
"""Post one lane release request to the enrolled Provisioner chat."""

import argparse
import json
import os
from pathlib import Path
import re
import sys
from uuid import UUID

TOOL = "provisioning.wake-provisioner.v1"
JOB = "provisioning-desktop-release"
DISPATCHER = "provisioning-desktop"


def target_lanes(request, worker):
    request_id = request["request_id"]
    if set(request) != {"request_id", "threads"} or not isinstance(request["threads"], list):
        raise ValueError("expected a release request ID and a list of thread IDs")
    threads = list(dict.fromkeys(request["threads"]))
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", request_id):
        raise ValueError("invalid release request ID")
    if not threads or any(str(UUID(thread)) != thread or thread == worker for thread in threads):
        raise ValueError("expected exact worker thread IDs")
    return threads


def release_message(request_id, threads):
    return "\n".join([
        f"Ascin lane release request {request_id}.",
        "Apply your idle-lane release instructions to these exact thread IDs in one turn.",
        *threads,
        "Restore each lane before moving to the next. Leave active lanes untouched and report each outcome.",
    ])


def wake(app, request):
    lanes = target_lanes(request, app.thread_id)
    return {"request_id": request["request_id"], "thread": app.thread_id,
            **app.queue(release_message(request["request_id"], lanes))}


def main():
    from thread_relay import CodexQueue

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path)
    parser.add_argument("--account", required=True)
    args = parser.parse_args()
    thread = str(UUID(os.environ["ASCIN_CODEX_PROVISIONER_THREAD"]))
    app = CodexQueue(os.environ.get("ASCIN_CODEX_BIN", "codex"), args.account, thread, args.socket)
    app.check()
    print(json.dumps(wake(app, json.load(sys.stdin))))


if __name__ == "__main__":
    from thread_relay import AppError

    try:
        main()
    except (AppError, OSError, KeyError, TypeError, ValueError) as error:
        sys.exit(f"Provisioner wake could not be confirmed: {error}")
