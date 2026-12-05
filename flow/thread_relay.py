#!/usr/bin/env python3
"""Start an opted-in Core Flow from Codex and deliver its owner notices."""
import argparse
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
from queue import Empty, Queue
import re
import sqlite3
import subprocess
import sys
import threading
import time

from ascin_flow import Client, encode
import originating_thread as thread
import provisioner_wake as provisioner


class AppError(RuntimeError):
    pass


class RetiredNotice(ValueError):
    pass


def job_data_operation(operation, dataset, core, jobs, **options):
    """Flow calls the relay's own classified replay-store retirement provider."""
    from job_data_adapters import operate
    return operate("thread-relay", operation, dataset, core, jobs, **options)


def codex_environment():
    return {key: value for key, value in os.environ.items() if not key.startswith("ASCIN_")}


class CodexRPC:
    """Use the authenticated local app-server daemon shared by the app client."""
    def __init__(self, child, *, min_gap=0):
        self.child = child
        self.min_gap = min_gap
        self.last_send = 0.0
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
        self.pace()
        self.child.stdin.write(encode(message) + "\n")
        self.child.stdin.flush()

    def pace(self):
        time.sleep(max(0, self.min_gap - (time.monotonic() - self.last_send)))
        self.last_send = time.monotonic()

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
                    raise AppError(f"Codex rejected {method}: {reply["error"]}")
                return reply["result"]
            if "id" in reply and "method" in reply:
                self.send({"id": reply["id"], "error": {"code": -32601, "message": "Relay only"}})
        raise AppError(f"Codex did not answer {method}")


class CodexSocketRPC(CodexRPC):
    def read(self):
        from websockets.exceptions import ConnectionClosed

        try:
            for message in self.child:
                self.messages.put(json.loads(message))
        except (ConnectionClosed, OSError, ValueError):
            pass
        finally:
            self.messages.put(None)

    def send(self, message):
        self.pace()
        self.child.send(encode(message))


@contextmanager
def codex_proxy(binary, socket):
    # The user account and Unix socket authorize app access. Core credentials
    # belong to the caller or receiver and are never sent to the app process.
    try:
        from websockets.exceptions import WebSocketException
        from websockets.sync.client import unix_connect
    except ImportError as error:
        raise AppError("install the desktop relay's websockets dependency") from error
    from socket import socketpair

    connection, peer = socketpair()
    try:
        with subprocess.Popen([binary, "app-server", "proxy", "--sock", str(socket)],
                              stdin=peer, stdout=peer, stderr=subprocess.DEVNULL,
                              env=codex_environment()) as child:
            try:
                peer.close()
                with unix_connect(sock=connection, proxy=None, open_timeout=5,
                                  close_timeout=2, max_size=None) as websocket:
                    rpc = CodexSocketRPC(websocket, min_gap=1)
                    rpc.call("initialize", clientInfo={"name":"ascin-thread-relay","version":"1"},
                             capabilities={"experimentalApi":True})
                    rpc.send({"method": "initialized"})
                    yield rpc
            finally:
                connection.close()
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
    except (OSError, WebSocketException) as error:
        raise AppError("Codex control socket connection failed") from error
    finally:
        connection.close()
        peer.close()


@contextmanager
def codex_read(binary):
    with subprocess.Popen([binary, "--no-daemon", "app-server", "--listen", "stdio://"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          env=codex_environment(), text=True) as child:
        try:
            rpc = CodexRPC(child, min_gap=1)
            rpc.call("initialize", clientInfo={"name":"ascin-thread-read","version":"1"},
                     capabilities={"experimentalApi":True})
            rpc.send({"method":"initialized"})
            yield rpc
        finally:
            child.stdin.close()
            try:
                child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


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

    def check_lanes(self, project, lanes):
        with self.connect() as rpc:
            self.check_account(rpc)
            for lane in lanes:
                target = rpc.call("thread/read", threadId=lane, includeTurns=False)["thread"]
                if (target["id"] != lane or target.get("projectId") != project
                        or target.get("parentThreadId") or target.get("attachedToThreadId")):
                    raise AppError("a release target is outside the enrolled role project")

    def recorded_post(self, text):
        with self.connect() as rpc:
            self.check_account(rpc)
            stored = self.read_thread(rpc, history=True)
            for turn in stored["turns"]:
                for item in turn["items"]:
                    if item["type"] == "userMessage" and len(item["content"]) == 1:
                        part = item["content"][0]
                        if (part["type"], part["text"]) == ("text", text):
                            return item["id"]
        return None

    def post(self, text, *, before_send=None):
        content = [{"type": "text", "text": text, "text_elements": []}]
        with self.connect() as rpc:
            self.check_account(rpc)
            if self.read_thread(rpc)["status"]["type"] not in ("idle", "notLoaded"):
                raise AppError("the enrolled thread is not idle")
            restored = rpc.call("thread/resume", threadId=self.thread_id)["thread"]
            if restored["id"] != self.thread_id or restored["status"]["type"] != "idle":
                raise AppError("the enrolled thread could not be opened for delivery")
            if before_send:
                before_send()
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


class CodexQueue(CodexApp):
    def __init__(self, binary, account, thread_id, socket=None):
        def connect():
            return codex_proxy(binary, socket) if socket else codex_read(binary)

        super().__init__(connect, account, thread_id)
        self.binary = binary
        self.socket = socket

    def queued_post(self, text):
        with self.connect() as rpc:
            self.check_account(rpc)
            cursor = None
            while True:
                result = rpc.call("thread/queue/list", threadId=self.thread_id, cursor=cursor)
                for item in result["data"]:
                    if len(item["input"]) == 1 and item["input"][0].get("type") == "text" and item["input"][0].get("text") == text:
                        return item["id"]
                cursor = result.get("nextCursor")
                if not cursor:
                    return None

    def resume_queued(self, queue_id):
        with self.connect() as rpc:
            self.check_account(rpc)
            return rpc.call("thread/queue/start", threadId=self.thread_id,
                            queuedSubmissionId=queue_id)["turn"]["id"]

    def queue(self, text):
        command = [self.binary, "queue", "--thread", self.thread_id, "--resume", "--message", text]
        if self.socket:
            command.extend(["--remote", f"unix://{self.socket}"])
        time.sleep(1)
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=30,
                                    env=codex_environment())
        except (OSError, subprocess.TimeoutExpired) as error:
            raise AppError("Codex queue delivery was not confirmed") from error
        queued = re.search(r"^Queued message ([\w-]+) for thread ([\w-]+)\.$", result.stdout,
                           re.MULTILINE)
        if result.returncode or queued is None or queued[2] != self.thread_id:
            raise AppError(f"Codex queue outcome uncertain: exit={result.returncode}; stdout={result.stdout.strip()}; stderr={result.stderr.strip()}")
        delivery = "queued-resume-unconfirmed" if result.stderr.strip() else "queued"
        return {"follow_up": queued[1], "delivery": delivery, "diagnostic": result.stderr.strip()}


def follow_up_text(notice, core_url):
    gate_path = f"/occurrences/{notice['gate']}/continue"
    evidence = notice.get("evidence", [])
    return (
        "Ascin owner scope decision\n"
        f"Case: {notice['issue']}\n"
        f"Gate: {notice['gate']}\n"
        f"Role: {notice['role']}\n"
        f"Available decision: {encode(notice['decisions'])}\n"
        + (f"Saved evidence: {encode(evidence)}\n" if evidence else "")
        + f"Owner continuation: PUT {core_url.rstrip('/')}{gate_path}\n\n"
        "The owner submits the answer as a JSON string using their authenticated Core connection. "
        "Acknowledge this notice without repeating the question or using tools.\n\n"
        f"{notice['question']}"
    )


def allowance_text(notice, allowance, core_url):
    label, units = thread.ALLOWANCE_LABELS[allowance["kind"]]
    lines = [
        "Ascin assignment paused for an allowance",
        f"Case: {notice['issue']}",
        f"Assignment: {allowance['assignment']}",
        f"Role: {notice['role']}",
        f"Notice: {notice['notice']}",
        f"Allowance: {label}. {allowance['detail']}",
    ]
    for key, heading in (("usage", "Recorded usage"), ("limit", "Limit")):
        value = f"{allowance[key]} {units}" if key in allowance else "unavailable"
        lines.append(f"{heading}: {value}")
    if reopen := allowance.get("reopens_at"):
        lines.append(f"Daily capacity reopens at {reopen} (UTC).")
    lines.append("Only the case owner can submit a decision using their authenticated Core connection.")
    for choice, action in allowance["decisions"].items():
        body = " with JSON " + encode(action["body"]) if "body" in action else ""
        lines.append(f"{choice}: {action['method']} {core_url.rstrip('/')}{action['path']}{body}")
    lines.append("Acknowledge this notice without using tools.")
    return "\n".join(lines)


def acceptance_text(notice):
    return (
        "Ascin disposable Test Acceptance passed\n"
        f"Case: {notice['issue']}\n"
        f"Acceptance receipt: {notice['report']}\n"
        f"Target: {notice['target']}\n"
        f"Retained artifact: {notice['artifact']}\n"
        f"Next action: {notice['next_action']}\n\n"
        "Acknowledge this notice without using tools."
    )


def open_posts(path):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE IF NOT EXISTS follow_ups("
               "notice TEXT PRIMARY KEY, content TEXT NOT NULL, item TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS owner_deliveries("
               "notice TEXT PRIMARY KEY, content TEXT NOT NULL, message TEXT NOT NULL, "
               "phase TEXT NOT NULL, queue_id TEXT, item TEXT, processing TEXT, diagnostic TEXT)")
    db.commit()
    return db


class ThreadRelay:
    def __init__(self, app, site, owner, public_key, posts, core_url, *,
                 provisioner_app=None, provisioner_project=None):
        self.app = app
        self.site = site
        self.owner = owner
        self.public_key = public_key
        self.posts = posts
        self.core_url = core_url
        self.provisioner = provisioner_app
        self.provisioner_project = provisioner_project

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
                or binding["issue"] != notice["issue"]):
            raise ValueError("notice does not match its originating-thread enrollment")
        notice_id = notice["notice"]
        fields = notice.keys() - {"enrollment"}
        if "allowance" in fields:
            allowance = thread.allowance_notice(notice)
            message = allowance_text(notice, allowance, self.core_url)
            return self.owner_post(notice_id, encode([binding, message]), message)
        if "report" in fields:
            report = notice["report"]
            if (fields != set(thread.ACCEPTANCE_FIELDS) or notice["outcome"] != "passed"
                    or not thread.core_reference(report)
                    or notice_id != thread.acceptance_packet_id(binding["issue"], report)):
                raise ValueError("invalid passing acceptance notice")
            message = acceptance_text(notice)
        else:
            thread.scope_notice_reference(notice)
            message = follow_up_text(notice, self.core_url)
        return self.owner_post(notice_id, encode([binding, message]), message)

    def owner_post(self, notice, content, message):
        if self.posts.execute("SELECT 1 FROM sqlite_master WHERE name='retired_owner_notices'").fetchone() and self.posts.execute(
                "SELECT 1 FROM retired_owner_notices WHERE notice=?", [notice]).fetchone():
            raise RetiredNotice("owner notice expired after explicit job cancellation")
        with self.posts:
            legacy = self.posts.execute("SELECT content,item FROM follow_ups WHERE notice=?", (notice,)).fetchone()
            if legacy and legacy[0] != content:
                raise ValueError("notice content differs from the recorded follow-up")
            self.posts.execute("INSERT INTO owner_deliveries(notice,content,message,phase,item) VALUES(?,?,?,?,?) ON CONFLICT(notice) DO NOTHING",
                               (notice, content, message, "confirmed" if legacy and legacy[1] else "uncertain" if legacy else "pending", legacy[1] if legacy else None))
            if self.posts.execute("SELECT content FROM owner_deliveries WHERE notice=?", (notice,)).fetchone()[0] != content:
                raise ValueError("notice content differs from the recorded follow-up")
        return self.reconcile_owner(notice)

    def reconcile_owner(self, notice):
        message, phase, queue_id, item, processing, diagnostic = self.posts.execute(
            "SELECT message,phase,queue_id,item,processing,diagnostic FROM owner_deliveries WHERE notice=?", (notice,)).fetchone()
        if phase == "pending":
            # Only preflight rejections are safe to retry. Commit send intent
            # before touching the queue; a lost acknowledgment never requeues.
            try:
                self.app.check()
            except (AppError, OSError) as error:
                with self.posts:
                    self.posts.execute("UPDATE owner_deliveries SET diagnostic=? WHERE notice=? AND phase='pending'", (str(error), notice))
                raise
            with self.posts:
                claimed = self.posts.execute("UPDATE owner_deliveries SET phase='sending' WHERE notice=? AND phase='pending'", (notice,)).rowcount
            if claimed:
                try:
                    result = self.app.queue(message)
                except (AppError, OSError, subprocess.TimeoutExpired) as error:
                    with self.posts:
                        self.posts.execute("UPDATE owner_deliveries SET phase='uncertain',diagnostic=? WHERE notice=? AND queue_id IS NULL AND item IS NULL", (str(error), notice))
                else:
                    with self.posts:
                        self.posts.execute("UPDATE owner_deliveries SET phase=?,queue_id=?,diagnostic=? WHERE notice=? AND item IS NULL", (result["delivery"], result["follow_up"], result.get("diagnostic", ""), notice))
            return self.reconcile_owner(notice)
        if not item:
            try:
                item = self.app.recorded_post(message)
                if item:
                    phase = "confirmed"
                else:
                    found = self.app.queued_post(message)
                    if found:
                        queue_id = found
                        phase = "queued-resume-unconfirmed"
                        if not processing:
                            try:
                                processing = self.app.resume_queued(queue_id)
                            except AppError as error:
                                diagnostic = "\n".join(dict.fromkeys(filter(None, (diagnostic, str(error)))))
            except (AppError, OSError) as error:
                diagnostic = "\n".join(dict.fromkeys(filter(None, (diagnostic, str(error)))))
            if phase == "sending" and not queue_id and not item:
                phase = "uncertain"
            with self.posts:
                self.posts.execute("UPDATE owner_deliveries SET phase=?,queue_id=COALESCE(queue_id,?),item=COALESCE(item,?),processing=COALESCE(processing,?),diagnostic=? WHERE notice=? AND item IS NULL", (phase, queue_id, item, processing, diagnostic, notice))
        outcome = {"notice": notice, "thread": self.app.thread_id, "delivery": phase,
                   "diagnostic": diagnostic or ""}
        if processing:
            outcome["processing"] = processing
        if queue_id:
            outcome["queue_id"] = queue_id
        if item:
            outcome["follow_up"] = item
        return outcome

    def reconcile_pending(self):
        for (notice,) in self.posts.execute("SELECT notice FROM owner_deliveries WHERE item IS NULL").fetchall():
            self.reconcile_owner(notice)

    def wake(self, request):
        lanes = provisioner.target_lanes({key:request[key] for key in ("request_id", "threads")},
                                         self.provisioner.thread_id)
        request_id = request["request_id"]

        def deliver():
            self.provisioner.check_lanes(self.provisioner_project, lanes)
            return encode(self.provisioner.queue(provisioner.release_message(request_id, lanes)))

        content = encode([self.provisioner.thread_id, self.provisioner_project, lanes])
        item = self.post_once("provisioner:" + request_id, content, deliver)
        return {"request_id": request_id, "thread": self.provisioner.thread_id,
                **{key:value for key,value in json.loads(item).items() if key != "diagnostic"}}

    def post_once(self, notice_id, content, deliver):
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
            item = deliver()
            with self.posts:
                self.posts.execute("UPDATE follow_ups SET item=? WHERE notice=?", (item, notice_id))
        return item

    def receive(self, receiver):
        work = receiver.call("POST", "/claim")
        if not work:
            return
        try:
            if work.get("retirement_origin_cancelled") is True:
                outcome = {"retired": True, "withdrawn": True, "error": "owner question withdrawn after explicit originating job cancellation"}
            elif (work["tool"], work["job"]) == (thread.TOOL, thread.JOB) and self.app:
                outcome = self.post(work["input"])
            elif (work["tool"], work["job"]) == (provisioner.TOOL, provisioner.JOB) and self.provisioner:
                outcome = self.wake(work["input"])
            else:
                outcome = {"error": "operation outside the desktop relay contract"}
        except RetiredNotice as error:
            outcome = {"retired": True, "error": str(error)}
        except (AppError, OSError, subprocess.TimeoutExpired) as error:
            if (work["tool"], work["job"]) == (thread.TOOL, thread.JOB) and "allowance" in work["input"]:
                # Keep the Core delivery attempt open for confirmation on replay.
                return
            outcome = {"error": str(error)}
        except (ValueError, KeyError, TypeError):
            outcome = {"error": "the desktop follow-up was not confirmed"}
        return receiver.call("PUT", "/outcomes/" + work["id"], {"attempt": work["attempt"], "outcome": outcome})

    def health(self, receiver):
        (self.app or self.provisioner).check()
        for binding in receiver.call("GET", "/connectors"):
            if not binding["revoked"] and binding["spec"]["expected_site"] == thread.SITE:
                receiver.call("PUT", f"/connectors/{binding['revision']}/health",
                              {"connected": True, "reported_site": thread.SITE})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, help="the app account's Codex control socket")
    parser.add_argument("--codex", default="codex")
    parser.add_argument("--site", required=True)
    parser.add_argument("--account", required=True, help="ChatGPT account email for this app daemon")
    parser.add_argument("--owner", help="Core participant mapped to that account")
    parser.add_argument("--allowed-thread", help="the originating Codex thread pinned by the app host")
    parser.add_argument("--public-key", type=Path)
    parser.add_argument("core", help="Core URL")
    modes = parser.add_subparsers(dest="mode", required=True)
    start = modes.add_parser("start", help="opt in and start as the Core owner, using the request on stdin")
    start.add_argument("--thread", required=True, help="originating thread selected by the owner")
    start.add_argument("--job", required=True)
    start.add_argument("--issue", required=True, help="reserved Core invocation ID")
    start.add_argument("--private-key", type=Path, required=True)
    serve = modes.add_parser("serve")
    serve.add_argument("--state", type=Path, required=True, help="one persistent database shared by this relay")
    serve.add_argument("--provisioner-thread", help="the enrolled desktop Provisioner chat")
    serve.add_argument("--provisioner-project", help="the enrolled Codex project for worker lanes")
    args = parser.parse_args()
    if args.mode == "serve" and bool(args.provisioner_thread) != bool(args.provisioner_project):
        parser.error("provide both --provisioner-thread and --provisioner-project")
    owner_settings = (args.owner, args.allowed_thread, args.public_key)
    owner_enabled = args.mode == "start" or any(owner_settings)
    if owner_enabled and (not all(owner_settings) or not args.socket):
        parser.error("owner notices require --socket, --owner, --allowed-thread and --public-key")
    if not owner_enabled and not args.provisioner_thread:
        parser.error("serve requires an owner thread or a Provisioner thread")

    os.umask(0o077)
    def connect():
        return codex_proxy(args.codex, args.socket)

    app = CodexQueue(args.codex, args.account, args.allowed_thread, args.socket) if owner_enabled else None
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
        provisioner_app = (CodexQueue(args.codex, args.account, args.provisioner_thread, args.socket)
                           if args.provisioner_thread else None)
        relay = ThreadRelay(app, args.site, args.owner, args.public_key, posts, args.core,
                            provisioner_app=provisioner_app, provisioner_project=args.provisioner_project)
        health_at = 0
        while True:
            try:
                if time.monotonic() >= health_at:
                    relay.health(receiver)
                    health_at = time.monotonic() + 25
                relay.reconcile_pending()
                relay.receive(receiver)
            except (AppError, OSError) as error:
                print(f"Thread relay communication: {error}", file=sys.stderr, flush=True)
                time.sleep(2)
            time.sleep(.2)


if __name__ == "__main__":
    main()
