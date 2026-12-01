#!/usr/bin/env python3
"""Start an opted-in Core Flow from Codex and deliver its owner scope gate."""
import argparse
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
from queue import Empty, Queue
import sqlite3
import subprocess
import sys
import threading
import time

from ascin_flow import Client, encode
import originating_thread as thread


class AppError(RuntimeError):
    pass


class CodexRPC:
    """Use the authenticated local app-server daemon shared by the app client."""
    def __init__(self, child):
        self.child = child
        self.messages = Queue()
        self.number = 0
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        try:
            for line in self.child.stdout:
                self.messages.put(json.loads(line))
        finally:
            self.messages.put(None)

    def send(self, message):
        self.child.stdin.write(encode(message) + "\n")
        self.child.stdin.flush()

    def call(self, method, **params):
        self.number += 1
        self.send({"id": self.number, "method": method, "params": params})
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                reply = self.messages.get(timeout=max(0, deadline - time.monotonic()))
            except Empty:
                break
            if reply is None:
                raise AppError("Codex app-server disconnected")
            if reply.get("id") == self.number and "method" not in reply:
                if "error" in reply:
                    raise AppError(f"Codex rejected {method}")
                return reply["result"]
            if "id" in reply and "method" in reply:
                self.send({"id": reply["id"], "error": {"code": -32601, "message": "Relay only"}})
        raise AppError(f"Codex did not answer {method}")


@contextmanager
def codex_proxy(binary, socket):
    # The user account and Unix socket authorize app access. Core credentials
    # belong to the caller or receiver and are never sent to the app process.
    environment = {key: value for key, value in os.environ.items() if not key.startswith("ASCIN_")}
    with subprocess.Popen([binary, "app-server", "proxy", "--sock", str(socket)],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          text=True, encoding="utf-8", env=environment) as child:
        try:
            rpc = CodexRPC(child)
            rpc.call("initialize", clientInfo={"name": "ascin-thread-relay", "version": "1"})
            rpc.send({"method": "initialized"})
            yield rpc
        finally:
            child.stdin.close()
            try:
                child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                child.kill()


class CodexApp:
    def __init__(self, connect, account, thread_id):
        self.connect = connect
        self.account = account
        self.thread_id = thread_id

    def check_account(self, rpc):
        account = rpc.call("account/read", refreshToken=False).get("account") or {}
        if (account.get("type"), account.get("email")) != ("chatgpt", self.account):
            raise AppError("the app-server account differs from the enrolled account")

    def read_thread(self, rpc, *, history=False):
        stored = rpc.call("thread/read", threadId=self.thread_id, includeTurns=history)["thread"]
        if stored["id"] != self.thread_id:
            raise AppError("the app-server returned a different thread")
        return stored

    def check(self):
        with self.connect() as rpc:
            self.check_account(rpc)
            self.read_thread(rpc)

    def post(self, text):
        content = [{"type": "text", "text": text, "text_elements": []}]
        with self.connect() as rpc:
            self.check_account(rpc)
            if self.read_thread(rpc)["status"]["type"] not in ("idle", "notLoaded"):
                raise AppError("the enrolled thread is not idle")
            restored = rpc.call("thread/resume", threadId=self.thread_id)["thread"]
            if restored["id"] != self.thread_id or restored["status"]["type"] != "idle":
                raise AppError("the enrolled thread could not be opened for delivery")
            turn_id = rpc.call("turn/start", threadId=self.thread_id, input=content,
                               approvalPolicy="never", sandboxPolicy={"type": "readOnly"})["turn"]["id"]
            for _ in range(15):
                stored = self.read_thread(rpc, history=True)
                for turn in stored["turns"]:
                    if turn["id"] == turn_id:
                        for item in turn["items"]:
                            if item["type"] == "userMessage" and len(item["content"]) == 1:
                                part = item["content"][0]
                                if (part["type"], part["text"]) == ("text", text):
                                    return item["id"]
                time.sleep(.1)
        raise AppError("the app-server did not confirm the follow-up in thread history")


def follow_up_text(notice, core_url):
    gate_path = f"/occurrences/{notice['gate']}/continue"
    return (
        "Ascin owner scope decision\n"
        f"Case: {notice['issue']}\n"
        f"Gate: {notice['gate']}\n"
        f"Role: {notice['role']}\n"
        f"Available decision: {encode(notice['decisions'])}\n"
        f"Owner continuation: PUT {core_url.rstrip('/')}{gate_path}\n\n"
        "The owner submits the answer as a JSON string using their authenticated Core connection. "
        "Acknowledge this notice without repeating the question or using tools.\n\n"
        f"{notice['question']}"
    )


def open_posts(path):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE IF NOT EXISTS follow_ups("
               "notice TEXT PRIMARY KEY, content TEXT NOT NULL, item TEXT)")
    return db


class ThreadRelay:
    def __init__(self, app, site, owner, public_key, posts, core_url):
        self.app = app
        self.site = site
        self.owner = owner
        self.public_key = public_key
        self.posts = posts
        self.core_url = core_url

    def enroll(self, selected_thread, job, issue, private_key):
        if selected_thread != self.app.thread_id:
            raise AppError("the selected thread differs from the allowed thread")
        self.app.check()
        binding = {"app_user": self.app.account, "host": self.site, "issue": issue, "job": job,
                   "owner": self.owner, "thread": selected_thread}
        return thread.sign_enrollment(binding, private_key)

    def post(self, notice):
        binding = thread.verify_enrollment(notice["enrollment"], self.public_key)
        destination = binding["host"], binding["app_user"], binding["owner"], binding["thread"]
        if (destination != (self.site, self.app.account, self.owner, self.app.thread_id)
                or binding["issue"] != notice["issue"]
                or not thread.core_reference(notice["gate"])
                or notice["notice"] != thread.packet_id(notice["issue"], notice["gate"])):
            raise ValueError("notice does not match its originating-thread enrollment")
        notice_id = notice["notice"]
        message = follow_up_text(notice, self.core_url)
        content = encode([binding, message])
        with self.posts:
            inserted = self.posts.execute(
                "INSERT INTO follow_ups VALUES(?,?,NULL) ON CONFLICT(notice) DO NOTHING",
                (notice_id, content)).rowcount
            prior_content, item = self.posts.execute(
                "SELECT content,item FROM follow_ups WHERE notice=?", (notice_id,)).fetchone()
            if prior_content != content:
                raise ValueError("notice content differs from the recorded follow-up")
            if not inserted and item is None:
                raise AppError("the existing follow-up has an unconfirmed outcome")
        if inserted:
            # Commit the reservation before sending. An unconfirmed write is
            # never issued a second time on this disposable route.
            item = self.app.post(message)
            with self.posts:
                self.posts.execute("UPDATE follow_ups SET item=? WHERE notice=?", (item, notice_id))
        return {"notice": notice_id, "thread": binding["thread"], "follow_up": item}

    def receive(self, receiver):
        work = receiver.call("POST", "/claim")
        if not work:
            return
        if work["tool"] != thread.TOOL or work["job"] != thread.JOB:
            outcome = {"error": "operation outside the owner scope relay contract"}
        else:
            try:
                outcome = self.post(work["input"])
            except (AppError, ValueError, KeyError, TypeError, OSError, subprocess.TimeoutExpired):
                outcome = {"error": "the originating-thread follow-up was not confirmed"}
        return receiver.call("PUT", "/outcomes/" + work["id"], {"attempt": work["attempt"], "outcome": outcome})

    def health(self, receiver):
        self.app.check()
        for binding in receiver.call("GET", "/connectors"):
            if not binding["revoked"] and binding["spec"]["expected_site"] == thread.SITE:
                receiver.call("PUT", f"/connectors/{binding['revision']}/health",
                              {"connected": True, "reported_site": thread.SITE})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True, help="the app account's Codex control socket")
    parser.add_argument("--codex", default="codex")
    parser.add_argument("--site", required=True)
    parser.add_argument("--account", required=True, help="ChatGPT account email for this app daemon")
    parser.add_argument("--owner", required=True, help="Core participant mapped to that account")
    parser.add_argument("--allowed-thread", required=True, help="the disposable Codex thread pinned by the app host")
    parser.add_argument("--public-key", type=Path, required=True)
    parser.add_argument("core", help="Core URL")
    modes = parser.add_subparsers(dest="mode", required=True)
    start = modes.add_parser("start", help="opt in and start as the Core owner, using the request on stdin")
    start.add_argument("--thread", required=True, help="originating thread selected by the owner")
    start.add_argument("--job", required=True)
    start.add_argument("--issue", required=True, help="reserved Core invocation ID")
    start.add_argument("--private-key", type=Path, required=True)
    serve = modes.add_parser("serve")
    serve.add_argument("--state", type=Path, required=True, help="one persistent database shared by this relay")
    args = parser.parse_args()

    os.umask(0o077)
    app = CodexApp(lambda: codex_proxy(args.codex, args.socket), args.account, args.allowed_thread)
    if args.mode == "start":
        owner = Client(args.core, os.environ["ASCIN_THREAD_OWNER_TOKEN"])
        request = sys.stdin.read(4097)
        if not request.strip() or len(request.encode()) > 4096:
            parser.error("expected a feature request within 4096 bytes")
        relay = ThreadRelay(app, args.site, args.owner, args.public_key, None, args.core)
        enrollment = relay.enroll(args.thread, args.job, args.issue, args.private_key)
        print(encode(owner.call("PUT", f"/invocations/{args.issue}", {
            "job": args.job, "tool": "flow.start.v1",
            "input": {"request": request, "originating_thread": enrollment},
        })))
        return

    receiver = Client(args.core.rstrip("/") + "/receivers/" + thread.RECEIVER,
                      os.environ["ASCIN_THREAD_RELAY_TOKEN"])
    with closing(open_posts(args.state)) as posts:
        relay = ThreadRelay(app, args.site, args.owner, args.public_key, posts, args.core)
        health_at = 0
        while True:
            try:
                if time.monotonic() >= health_at:
                    relay.health(receiver)
                    health_at = time.monotonic() + 25
                relay.receive(receiver)
            except (AppError, OSError) as error:
                print(f"Thread relay communication: {error}", file=sys.stderr, flush=True)
                time.sleep(2)
            time.sleep(.2)


if __name__ == "__main__":
    main()
