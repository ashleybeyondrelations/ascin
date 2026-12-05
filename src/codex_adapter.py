"""Agent Provisioning adapter. JSON lines on stdin/stdout are the assignment's capability."""
import json
import os
import queue
import subprocess
import sys
import threading
import time
import uuid


def write(stream, packet):
    stream.write(json.dumps(packet) + "\n")
    stream.flush()


def exchange(event, **fields):
    write(sys.stdout, {"event": event, **fields})
    return json.loads(input())


def open_project_thread(session):
    if os.environ.get("ASCIN_CODEX_OPEN_PROJECT_THREADS") != "1":
        return
    try:
        thread_id = uuid.UUID(session)
        environment = {key:value for key,value in os.environ.items() if not key.startswith("ASCIN_")}
        subprocess.run(["xdg-open", f"codex://threads/{thread_id}"], env=environment,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       check=True, timeout=3)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"Could not open project thread in the desktop: {error}", file=sys.stderr, flush=True)
    else:
        write(sys.stdout, {"event": "desktop_opened"})


class AllowancePause(Exception):
    pass


class Yielded(Exception):
    pass


class WriterBusy(Exception):
    pass


class ArchivedLane(Exception):
    def __init__(self, session, detail):
        self.session, self.detail = session, detail


class ProviderFailure(RuntimeError):
    def __init__(self, kind, detail):
        super().__init__(detail)
        self.kind = kind


class ProviderRpcError(ProviderFailure):
    def __init__(self, method, error):
        super().__init__(provider_stop(error.get("data"), error["message"]), method + ": " + error["message"])


def provider_stop(info, message):
    if isinstance(info, dict) and "codexErrorInfo" in info:
        info = info["codexErrorInfo"]
    if info in ("cyberPolicy", "bioPolicy", "misalignmentPolicyViolation", "inferenceHookDenied",
                "policyCapacityUnavailable", "tooManyDenials") or (
            "flagged for possible cybersecurity risk" in message.casefold()):
        return "policy"
    if isinstance(info, dict) and set(info) & {"httpConnectionFailed","responseStreamConnectionFailed",
                                               "responseStreamDisconnected","responseTooManyFailedAttempts"}:
        return "disconnected"
    return "unknown"


def failure_from_turn(turn):
    error = turn.get("error") or {}
    detail = error.get("message") or "The provider ended the turn without completion."
    return ProviderFailure(provider_stop(error.get("codexErrorInfo"), detail), detail)


class Reconnect(Exception):
    def __init__(self, session, call_id, wait, receipt):
        self.session, self.call_id, self.wait, self.receipt = session, call_id, wait, receipt


def run(provider, request, recovery=None):
    messages = queue.Queue()
    deadline = time.monotonic() + request.get("limits", {}).get("seconds", 600)

    def receive():
        try:
            for line in provider.stdout:
                messages.put(json.loads(line))
        finally:
            messages.put(None)

    threading.Thread(target=receive, daemon=True).start()
    settings = request["settings"]
    worker = settings.get("worker", {})
    headless = worker.get("mode") == "headless"
    reused = worker.get("reuse") if headless else settings.get("role_thread_reuse")
    project_root = None if headless else settings.get("role_thread_root")
    usage_base = None
    prior_usage = request.get("limits", {}).get("assignment_tokens", 0)
    pending_usage = []
    tools = {t["id"].replace(".", "_"): t for t in settings["tools"]}
    dynamic = [{"type": "function", "name": name, "description": t["description"],
                "inputSchema": t.get("input_schema", {"type":"object","properties":{},"additionalProperties":False})} for name, t in tools.items()]
    session = None
    turn = None
    restored_receipt = None

    def account_usage(fields):
        nonlocal usage_base
        usage = fields["tokenUsage"]
        total = usage["total"]["totalTokens"]
        if reused or request.get("continuation") or worker.get("replaced"):
            if usage_base is None:
                usage_base = total - usage["last"]["totalTokens"]
            total = prior_usage + max(0, total - usage_base)
        measured = {}
        for name in ("inputTokens","cachedInputTokens","outputTokens","reasoningOutputTokens"):
            if type(usage["last"].get(name)) is int and usage["last"][name] >= 0:
                measured[name] = usage["last"][name]
        return exchange("usage", tokens=total, turn=fields.get("turnId"), breakdown=measured)

    def next_message():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AllowancePause("provider time allowance exhausted")
        try:
            msg = messages.get(timeout=remaining)
        except queue.Empty:
            raise AllowancePause("provider time allowance exhausted") from None
        if msg is None:
            raise ProviderFailure("disconnected", "The provider connection closed.")
        return msg

    def rpc(number, method, **params):
        write(provider.stdin, {"id": number, "method": method, "params": params})
        while True:
            msg = next_message()
            if msg.get("id") == number and "method" not in msg:
                if "error" in msg:
                    raise ProviderRpcError(method, msg["error"])
                return msg["result"]
            handle(msg)

    def handle(msg):
        nonlocal deadline
        method = msg.get("method")
        fields = msg.get("params", {})
        if method == "error" and session is not None and fields.get("threadId") == session:
            error = fields.get("error") or {}
            if provider_stop(error.get("codexErrorInfo"), error.get("message", "")) == "policy":
                failure = failure_from_turn({"error": error})
                exchange("provider_policy", detail=str(failure))
                raise failure
        if method == "thread/tokenUsage/updated" and session is not None and fields.get("threadId") == session:
            if reused and turn is None:
                pending_usage.append(msg)
                return
            if reused and fields.get("turnId") != turn:
                return
            pause = account_usage(fields).get("pause")
            if pause:
                raise AllowancePause(pause)
            return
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
        elif turn is None or fields.get("turnId") != turn:
            result = {"state": "failed", "detail": "tool request does not match the admitted provider turn"}
        elif tool is None:
            result = {"state": "failed", "detail": "unregistered action"}
        else:
            started = time.monotonic()
            result = exchange("call", tool=tool["id"], call_id=fields.get("callId"),
                              input=fields["arguments"] if tool.get("protocol") else None, turn=turn)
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
    if record := request.get("reconcile"):
        if not record.get("session") or not record.get("turn"):
            raise ProviderFailure("unknown", "The previous turn start was not acknowledged.")
        thread_id = record["session"]
        inspected = rpc(9, "thread/read", threadId=thread_id, includeTurns=False)["thread"]
        if inspected["id"] != thread_id:
            raise ProviderFailure("unknown", "Provider returned a different thread during reconciliation.")
        if inspected.get("status", {}).get("type") == "active":
            exchange("reconciled", status="active")
            return True
        turns = rpc(10, "thread/turns/list", threadId=thread_id, limit=20, itemsView="summary")["data"]
        previous = next((t for t in turns if t["id"] == record["turn"]), None)
        if previous is None:
            raise ProviderFailure("unknown", "The provider did not confirm the saved turn.")
        status = previous["status"]
        if status == "failed" or previous.get("error"):
            failure = failure_from_turn(previous)
            if failure.kind != "disconnected" or status not in ("failed", "interrupted"):
                raise failure
            status = "interrupted"
        if status not in ("completed", "interrupted", "inProgress"):
            raise ProviderFailure("unknown", "The provider did not confirm the previous turn outcome.")
        exchange("reconciled", status="active" if status == "inProgress" else status)
        return True
    if project_root and (not os.path.isabs(project_root) or not os.path.isdir(project_root)):
        raise RuntimeError("configured Codex project root must be an existing absolute directory")
    options = dict(cwd=project_root or os.getcwd(), sandbox="read-only", approvalPolicy="never",
                   model=settings["model"], config={"model_reasoning_effort":settings["effort"]},
                   developerInstructions=settings["purpose"] + " " + settings["handoff"] +
                   " Use only the tools supplied with this assignment.")

    def resume(thread_id):
        try:
            return rpc(2, "thread/resume", threadId=thread_id, **options)
        except ProviderRpcError as error:
            detail = str(error)
            if error.kind == "policy":
                raise
            if detail == f"thread/resume: thread {thread_id} already has an active writer":
                raise WriterBusy(thread_id) from None
            if (recovery is None and
                    detail.startswith(f"thread/resume: session {thread_id} is archived.")):
                raise ArchivedLane(thread_id, detail) from None
            if recovery is None and detail in (f"thread/resume: thread {thread_id} not found",
                                 f"thread/resume: no rollout found for thread id {thread_id}"):
                raise ProviderFailure("missing", detail) from None
            raise

    instructions = request["instructions"]
    title = None
    if request.get("continuation"):
        thread = resume(request["continuation"])
        session = thread["thread"]["id"]
        if session != request["continuation"]:
            raise RuntimeError("allowance continuation selected a different provider thread")
        exchange("session", session=session, model=thread["model"], effort=thread.get("reasoningEffort"))
        instructions = "Continue the interrupted assignment using your existing work and receipts. Original assignment follows.\n" + instructions
    elif recovery is None and reused:
        thread = resume(reused)
        identity = thread["thread"]
        if (identity["id"] != reused or identity.get("parentThreadId")
                or (not headless and identity.get("projectId") != settings["role_thread_project"])):
            raise RuntimeError("reused thread differs from the reserved project thread")
        session = reused
        exchange("session", session=session, model=thread["model"], effort=thread.get("reasoningEffort"))
        if headless or settings.get("role_thread_same_case"):
            instructions = "New assignment on the same Ascin case. Follow the current handoff.\n\n" + instructions
        else:
            instructions = "New Ascin case. Use the brief, source and tools for this assignment.\n\n" + instructions
    elif recovery is None:
        # Presentation is separate from the isolated working directory and tool authority.
        number = request.get("role_thread_number")
        if number is not None:
            configured_project = os.environ.get("ASCIN_CODEX_PROJECT_ID", "").strip()
            project_id = settings.get("role_thread_project", configured_project)
            if not project_id:
                project_id = rpc(5, "project/create", idempotencyKey="ascin-flows-project-v1",
                                 name="Ascin Flows", roots=[])["project"]["id"]
            options["projectId"] = project_id
        thread = rpc(2, "thread/start", ephemeral=False, dynamicTools=dynamic,
                     environments=[], selectedCapabilityRoots=[], allowProviderModelFallback=False, **options)
        session = thread["thread"]["id"]
        exchange("session", session=session, model=thread["model"], effort=thread.get("reasoningEffort"))
        if number is not None:
            if thread["thread"].get("projectId") != project_id or thread["thread"].get("parentThreadId"):
                raise RuntimeError("provider started the thread outside the requested Ascin project")
            name = settings["name"]
            if settings.get("role_thread_naming") == "underscore":
                title = f"{name}_{number}"
            else:
                title = f"{name} {number:02d}"
    else:
        thread = resume(recovery.session)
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
    if worker.get("replaced") and not request.get("continuation"):
        instructions += ("\n\nContinue the same assignment from these settled case receipts. Inspect and reuse "
                         "their saved outputs and reconcile prior effects before requesting new work.\n"
                         + json.dumps(request.get("checkpoint", [])))
    if not exchange("turn_starting", session=session).get("ok"):
        raise ProviderFailure("unknown", "Provisioning did not admit a new provider turn.")
    try:
        turn = rpc(3, "turn/start", threadId=session, model=settings["model"], effort=settings["effort"],
                   environments=[], input=[{"type": "text", "text": instructions}])["turn"]["id"]
    except AllowancePause:
        raise ProviderFailure("unknown", "The previous turn start was not acknowledged.") from None
    exchange("turn_started", session=session, turn=turn)
    try:
        for message in pending_usage:
            handle(message)
        if title:
            try:
                rpc(6, "thread/name/set", threadId=session, name=title)
                title = None
                if project_root:
                    open_project_thread(session)
            except RuntimeError as error:
                if isinstance(error, ProviderFailure) and error.kind == "policy":
                    raise
                # The first message may not yet have flushed to the thread store.
                print(str(error), file=sys.stderr, flush=True)
        while True:
            msg = next_message()
            fields = msg.get("params", {})
            if msg.get("method") == "turn/completed" and fields.get("threadId") == session and fields["turn"]["id"] == turn:
                finished = fields["turn"]
                if finished["status"] != "completed" or finished.get("error"):
                    failure = failure_from_turn(finished)
                    exchange("turn_settled", turn=turn, status=finished["status"],
                             kind=failure.kind, detail=str(failure))
                    raise failure
                exchange("turn_settled", turn=turn, status="completed")
                return
            handle(msg)

    except AllowancePause:
        deadline = time.monotonic() + 2
        try:
            write(provider.stdin, {"id": 4, "method": "turn/interrupt",
                                   "params": {"threadId": session, "turnId": turn}})
            while True:
                msg = next_message()
                fields = msg.get("params", {})
                if fields.get("threadId") != session:
                    continue
                if msg.get("method") == "thread/tokenUsage/updated" and (not reused or fields.get("turnId") == turn):
                    account_usage(fields)
                elif msg.get("method") == "turn/completed" and fields["turn"]["id"] == turn:
                    finished = fields["turn"]
                    if finished["status"] not in ("completed", "interrupted") or finished.get("error"):
                        failure = failure_from_turn(finished)
                        exchange("turn_settled", turn=turn, status=finished["status"],
                                 kind=failure.kind, detail=str(failure))
                        raise failure
                    exchange("turn_settled", turn=turn, status=finished["status"])
                    break
                elif msg.get("method") == "error":
                    handle(msg)
        except (AllowancePause, BrokenPipeError):
            raise ProviderFailure("disconnected", "The provider did not confirm interruption.") from None
        raise
    finally:
        if (request.get("role_thread_number") is not None or headless) and provider.poll() is None:
            if title:
                deadline = time.monotonic() + 2
                try:
                    rpc(8, "thread/name/set", threadId=session, name=title)
                    if project_root:
                        open_project_thread(session)
                except (AllowancePause, RuntimeError, BrokenPipeError) as error:
                    print(str(error), file=sys.stderr, flush=True)
            deadline = time.monotonic() + 2
            try:
                rpc(7, "thread/unsubscribe", threadId=session)
            except ProviderFailure as error:
                if error.kind == "policy":
                    raise
            except (AllowancePause, RuntimeError, BrokenPipeError):
                pass



def sidebar_cleanup(request):
    """No turns or tools: reserve one exact idle worker, then ask Core again."""
    session = str(uuid.UUID(request["session"]))
    if session != request["session"]:
        raise ValueError("noncanonical worker session")
    project = request["project"]
    args = [os.environ.get("ASCIN_CODEX_BIN", "codex"), "--no-daemon", "app-server",
            "--listen", "stdio://"]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, encoding="utf-8") as provider:
        messages = queue.Queue()
        def receive():
            try:
                for line in provider.stdout:
                    messages.put(json.loads(line))
            finally:
                messages.put(None)
        threading.Thread(target=receive, daemon=True).start()
        deadline = time.monotonic() + 15
        number = 0
        archive_requested = False

        def rpc(method, **params):
            nonlocal number
            number += 1
            write(provider.stdin, {"id": number, "method": method, "params": params})
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError("sidebar cleanup provider timeout")
                reply = messages.get(timeout=remaining)
                if reply is None:
                    raise RuntimeError("sidebar cleanup provider disconnected")
                if reply.get("id") == number and "method" not in reply:
                    if "error" in reply:
                        raise ProviderRpcError(method, reply["error"])
                    return reply["result"]
                if "id" in reply and "method" in reply:
                    write(provider.stdin, {"id":reply["id"],"error":{
                        "code":-32601,"message":"sidebar cleanup does not admit tools"}})

        def identity(thread):
            return (thread.get("id") == session and not thread.get("parentThreadId")
                    and not thread.get("attachedToThreadId")
                    and (project is None or thread.get("projectId") == project))

        def answer(state, reason=None):
            write(sys.stdout, {"session":session,"state":state,"reason":reason})

        try:
            rpc("initialize", clientInfo={"name":"ascin-sidebar-cleanup","version":"1"},
                capabilities={"experimentalApi":True})
            write(provider.stdin, {"method":"initialized"})
            # A missing archive reply is not authority to archive again. Inspect
            # the provider's archived collection for this exact stored identity.
            cursor = None
            while True:
                args = {"archived":True,"limit":100}
                if cursor is not None:
                    args["cursor"] = cursor
                page = rpc("thread/list", **args)
                for thread in page["data"]:
                    if thread.get("id") == session:
                        if not identity(thread):
                            answer("held", "archived identity differs from assignment")
                        else:
                            answer("archived")
                        return
                cursor = page.get("nextCursor")
                if not cursor:
                    break
            thread = rpc("thread/read", threadId=session, includeTurns=False)["thread"]
            if not identity(thread) or thread.get("status", {}).get("type") not in ("idle","notLoaded"):
                answer("held", "provider identity or idle status not confirmed")
                return
            # A separate live writer makes resume fail. Do not detach or
            # interrupt it. The acquired writer fences competing provider turns.
            resumed = rpc("thread/resume", threadId=session)["thread"]
            if not identity(resumed) or resumed.get("status", {}).get("type") != "idle":
                answer("held", "provider writer or terminal turn not confirmed")
                return
            answer("ready")
            if json.loads(input()) != {"archive":session}:
                raise RuntimeError("sidebar cleanup authorization changed")
            deadline = time.monotonic() + 10
            checked = rpc("thread/read", threadId=session, includeTurns=False)["thread"]
            if not identity(checked) or checked.get("status", {}).get("type") != "idle":
                answer("held", "provider thread is no longer idle")
                return
            archive_requested = True
            rpc("thread/archive", threadId=session)
            answer("archived")
        except ProviderRpcError as error:
            # The archive request may have taken effect before the error. Core
            # will retain uncertainty and reconcile via the archived collection.
            if not archive_requested and error.kind == "policy":
                answer("held", "provider policy hold")
            elif not archive_requested and "active writer" in str(error):
                answer("held", "provider session has an active writer")
            else:
                raise
        finally:
            try:
                provider.stdin.close()
            except BrokenPipeError:
                pass
            try:
                provider.wait(timeout=3)
            except subprocess.TimeoutExpired:
                provider.kill()
                provider.wait()


def main():
    request = json.loads(input())
    if sys.argv[1:] == ['--sidebar-cleanup']:
        sidebar_cleanup(request)
        return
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
                if run(provider, request, recovery):
                    return
            except Reconnect as dropped:
                recovery = dropped
                continue
            except AllowancePause as pause:
                write(sys.stdout, {"event": "allowance_pause", "detail": str(pause)})
                return
            except Yielded:
                pass
            finally:
                # EOF lets the provider flush its session and relinquish its writer lease.
                try:
                    provider.stdin.close()
                except BrokenPipeError:
                    pass
                try:
                    provider.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    provider.kill()
                    provider.wait()
        break
    write(sys.stdout, {"event": "done"})


if __name__ == "__main__":
    try:
        main()
    except WriterBusy as busy:
        # The provider process has exited and no turn was submitted.
        write(sys.stdout, {"event": "writer_busy", "session": str(busy)})
    except ArchivedLane as archived:
        write(sys.stdout, {"event": "archived_lane", "session":archived.session,
                           "detail":archived.detail})
    except ProviderFailure as error:
        write(sys.stdout, {"event": "provider_stop", "kind":error.kind, "detail":str(error)})
    except Exception as error:
        write(sys.stdout, {"event": "error", "detail": str(error)})
        sys.exit(1)
