"""Agent Provisioning adapter. JSON lines on stdin/stdout are the assignment's capability."""
import json
import os
import queue
import subprocess
import sys
import threading
import time


def write(stream, packet):
    stream.write(json.dumps(packet) + "\n")
    stream.flush()


def exchange(event, **fields):
    write(sys.stdout, {"event": event, **fields})
    return json.loads(input())


class Yielded(Exception):
    pass


class Reconnect(Exception):
    def __init__(self, session, call_id, wait, receipt):
        self.session, self.call_id, self.wait, self.receipt = session, call_id, wait, receipt


def run(provider, request, recovery=None):
    messages = queue.Queue()
    deadline = time.monotonic() + 300

    def receive():
        try:
            for line in provider.stdout:
                messages.put(json.loads(line))
        finally:
            messages.put(None)

    threading.Thread(target=receive, daemon=True).start()
    settings = request["settings"]
    tools = {t["id"].replace(".", "_"): t for t in settings["tools"]}
    dynamic = [{"type": "function", "name": name, "description": t["description"],
                "inputSchema": t.get("input_schema", {"type":"object","properties":{},"additionalProperties":False})} for name, t in tools.items()]
    session = None
    restored_receipt = None

    def next_message():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("provider deadline expired")
        try:
            msg = messages.get(timeout=remaining)
        except queue.Empty:
            raise TimeoutError("provider deadline expired") from None
        if msg is None:
            raise RuntimeError("provider disconnected")
        return msg

    def rpc(number, method, **params):
        write(provider.stdin, {"id": number, "method": method, "params": params})
        while True:
            msg = next_message()
            if msg.get("id") == number and "method" not in msg:
                if "error" in msg:
                    raise RuntimeError(method + ": " + msg["error"]["message"])
                return msg["result"]
            handle(msg)

    def handle(msg):
        nonlocal deadline
        method = msg.get("method")
        fields = msg.get("params", {})
        if method == "model/rerouted":
            raise RuntimeError("provider rerouted the requested model")
        if "id" not in msg or not method:
            return
        if method != "item/tool/call" or session is None or fields.get("threadId") != session:
            write(provider.stdin, {"id": msg["id"], "error": {"code": -32601, "message": "unavailable"}})
            return
        tool = tools.get(fields.get("tool"))
        if recovery and fields.get("callId") == recovery.call_id:
            if restored_receipt is None:
                raise RuntimeError("provider replayed a tool before resumption completed")
            result = restored_receipt
        elif tool is None:
            result = {"state": "failed", "detail": "unregistered action"}
        else:
            started=time.monotonic()
            result = exchange("call", tool=tool["id"], call_id=fields.get("callId"), input=fields["arguments"] if tool.get("protocol") else None)
            if result.get("yielded"):
                raise Yielded()
            interval = result.get("poll_ms", 100) / 1000
            wait = result.get("waiting")
            while "waiting" in result:
                if provider.poll() is not None:
                    if request["restore_session"] and recovery is None:
                        raise Reconnect(session, fields["callId"], wait, None)
                    raise RuntimeError("provider disconnected during a held wait")
                time.sleep(interval)
                result = exchange("collect", waiting=result["waiting"])
            deadline+=time.monotonic()-started
        try:
            write(provider.stdin, {"id": msg["id"], "result": {
                "success": result["state"] == "succeeded",
                "contentItems": [{"type": "inputText", "text": json.dumps(result)}]}})
        except BrokenPipeError:
            if request["restore_session"] and recovery is None and tool and wait:
                raise Reconnect(session, fields["callId"], wait, result)
            raise

    rpc(1, "initialize", clientInfo={"name": "ascin", "version": "1"},
        capabilities={"experimentalApi": True})
    write(provider.stdin, {"method": "initialized"})
    options = dict(cwd=os.getcwd(), sandbox="read-only", approvalPolicy="never",
                   model=settings["model"], config={"model_reasoning_effort":settings["effort"]},
                   developerInstructions=settings["purpose"] + " " + settings["handoff"] +
                   " Use only the tools supplied with this assignment.")
    instructions = request["instructions"]
    if recovery is None:
        thread = rpc(2, "thread/start", ephemeral=not request["restore_session"], dynamicTools=dynamic,
                     environments=[], selectedCapabilityRoots=[], allowProviderModelFallback=False, **options)
        session = thread["thread"]["id"]
        exchange("session", session=session, model=thread["model"], effort=thread.get("reasoningEffort"))
    else:
        thread = rpc(2, "thread/resume", threadId=recovery.session, **options)
        session = thread["thread"]["id"]
        if (session, thread["model"], thread.get("reasoningEffort")) != (recovery.session,settings["model"],settings["effort"]):
            raise RuntimeError("resumed provider thread differs from the enrolled session")
        if request.get("recovery"):
            exchange("session",session=session,model=thread["model"],effort=thread.get("reasoningEffort"))
        restored_receipt = recovery.receipt
        while restored_receipt is None or "waiting" in restored_receipt:
            restored_receipt = exchange("collect", waiting=recovery.wait)
            if "waiting" in restored_receipt:
                time.sleep(.05)
        if restored_receipt.get("id") != recovery.wait:
            raise RuntimeError("held call could not be recovered")
        instructions = ("Continue from this completed tool call. Its receipt follows. " +
                        json.dumps(restored_receipt))
    turn = rpc(3, "turn/start", threadId=session, model=settings["model"], effort=settings["effort"],
               input=[{"type": "text", "text": instructions}])["turn"]["id"]
    while True:
        msg = next_message()
        fields = msg.get("params", {})
        if msg.get("method") == "turn/completed" and fields.get("threadId") == session and fields["turn"]["id"] == turn:
            if fields["turn"]["status"] != "completed":
                error = fields["turn"].get("error") or {}
                raise RuntimeError(error.get("message") or "inference turn did not complete")
            return
        handle(msg)


def main():
    request = json.loads(input())
    args = [os.environ.get("ASCIN_CODEX_BIN", "codex"), "--no-daemon", "app-server", "--listen", "stdio://",
            "-c", "web_search='disabled'", "-c", "mcp_servers={}"]
    for feature in ("shell_tool", "unified_exec", "apps", "plugins", "hooks", "multi_agent", "image_generation"):
        args.extend(["--disable", feature])
    saved=request.get("recovery")
    recovery=Reconnect(saved["session"],saved["call_id"],saved["wait"],None) if saved else None
    while True:
        with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              text=True, encoding="utf-8") as provider:
            try:
                run(provider, request, recovery)
            except Reconnect as dropped:
                recovery = dropped
                continue
            except Yielded:
                pass
            finally:
                provider.kill()
        break
    write(sys.stdout, {"event": "done"})


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        write(sys.stdout, {"event": "error", "detail": str(error)})
        sys.exit(1)
