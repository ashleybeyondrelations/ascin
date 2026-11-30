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


def run(provider, request):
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
        if tool is None:
            result = {"state": "failed", "detail": "unregistered action"}
        else:
            started=time.monotonic()
            result = exchange("call", tool=tool["id"], input=fields["arguments"] if tool.get("protocol") else None)
            if result.get("yielded"):
                raise Yielded()
            interval = result.get("poll_ms", 100) / 1000
            while "waiting" in result:
                if provider.poll() is not None:
                    raise RuntimeError("provider disconnected during a held wait")
                time.sleep(interval)
                result = exchange("collect", waiting=result["waiting"])
            deadline+=time.monotonic()-started
        write(provider.stdin, {"id": msg["id"], "result": {
            "success": result["state"] == "succeeded",
            "contentItems": [{"type": "inputText", "text": json.dumps(result)}]}})

    rpc(1, "initialize", clientInfo={"name": "ascin", "version": "1"},
        capabilities={"experimentalApi": True})
    write(provider.stdin, {"method": "initialized"})
    thread = rpc(2, "thread/start", cwd=os.getcwd(), ephemeral=True, dynamicTools=dynamic,
                 environments=[], selectedCapabilityRoots=[], sandbox="read-only", approvalPolicy="never",
                 model=settings["model"], allowProviderModelFallback=False,
                 config={"model_reasoning_effort": settings["effort"]},
                 developerInstructions=(settings["purpose"] + " " + settings["handoff"] +
                    " Use only the tools supplied with this assignment."))
    session = thread["thread"]["id"]
    exchange("session", session=session, model=thread["model"], effort=thread.get("reasoningEffort"))
    turn = rpc(3, "turn/start", threadId=session, model=settings["model"], effort=settings["effort"],
               input=[{"type": "text", "text": request["instructions"]}])["turn"]["id"]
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
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, encoding="utf-8") as provider:
        try:
            run(provider, request)
        except Yielded:
            pass
        finally:
            provider.kill()
    write(sys.stdout, {"event": "done"})


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        write(sys.stdout, {"event": "error", "detail": str(error)})
        sys.exit(1)
