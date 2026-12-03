"""Check role thread selection at the Codex provider boundary."""
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest import TestCase, main
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import codex_adapter


class RoleThreadAdapter(TestCase):
    def exercise(self, root, *, reuse):
        thread = "11111111-1111-4111-8111-111111111111"
        metadata = {"id":thread,"projectId":"ascin"}
        settings = {"tools":[],"name":"Coder","model":"test","effort":"medium",
                    "purpose":"Develop","handoff":"Report","role_thread_project":"ascin",
                    "role_thread_root":root,"role_thread_naming":"underscore"}
        if reuse:
            settings["role_thread_reuse"] = thread
        events = [{"id":1,"result":{}},
                  {"id":2,"result":{"thread":metadata,"model":"test","reasoningEffort":"medium"}},
                  {"id":3,"result":{"turn":{"id":"turn"}}}]
        if not reuse:
            events.append({"id":6,"result":{}})
        for total, last, turn in ((900, 50, "old-turn"), (1100, 100, "turn"), (1140, 40, "turn")):
            events.append({"method":"thread/tokenUsage/updated","params":{"threadId":thread,
                "turnId":turn,
                "tokenUsage":{"total":{"totalTokens":total},"last":{"totalTokens":last}}}})
        events.extend([{"method":"turn/completed","params":{"threadId":thread,
                        "turn":{"status":"completed","id":"turn"}}}, {"id":7,"result":{}}])
        provider = SimpleNamespace(stdin=StringIO(), stdout=StringIO("\n".join(map(json.dumps, events))),
                                   poll=lambda:None)

        def provision(method, **fields):
            return {"ok": True} if method == "turn_starting" else {}

        with (patch.object(codex_adapter, "exchange", side_effect=provision) as exchange,
              patch.object(codex_adapter, "open_project_thread") as desktop):
            codex_adapter.run(provider, {"settings":settings,"instructions":"Second case",
                "role_thread_number":1,"limits":{"assignment_tokens":17}})
        requests = [json.loads(line) for line in provider.stdin.getvalue().splitlines()]
        self.assertEqual(requests[2]["params"]["cwd"], root)
        self.assertEqual(requests[3]["params"]["environments"], [])
        self.assertEqual(requests[3]["params"]["threadId"], thread)
        usage = [entry.kwargs["tokens"] for entry in exchange.call_args_list if entry.args == ("usage",)]
        if reuse:
            self.assertEqual(requests[2]["method"], "thread/resume")
            self.assertEqual(requests[2]["params"]["threadId"], thread)
            self.assertIn("New Ascin case", requests[3]["params"]["input"][0]["text"])
            self.assertEqual(usage, [117, 157])
            desktop.assert_not_called()
        else:
            self.assertEqual(requests[2]["method"], "thread/start")
            self.assertEqual(requests[2]["params"]["projectId"], "ascin")
            self.assertEqual(requests[4]["params"]["name"], "Coder_1")
            desktop.assert_called_once_with(thread)

    def test_fresh_thread_uses_project_root_and_opens(self):
        with tempfile.TemporaryDirectory() as root:
            self.exercise(root, reuse=False)

    def test_reuse_preserves_name_and_charges_new_usage(self):
        with tempfile.TemporaryDirectory() as root:
            self.exercise(root, reuse=True)

    def test_writer_rejection_happens_before_session_or_turn(self):
        thread = "11111111-1111-4111-8111-111111111111"
        settings = {"tools": [], "model": "test", "effort": "medium", "purpose": "Develop",
                    "handoff": "Report", "role_thread_reuse": thread}
        events = [{"id": 1, "result": {}}, {"id": 2, "error": {
            "message": f"thread {thread} already has an active writer"}}]
        provider = SimpleNamespace(stdin=StringIO(), stdout=StringIO("\n".join(map(json.dumps, events))))
        with patch.object(codex_adapter, "exchange") as exchange:
            with self.assertRaisesRegex(codex_adapter.WriterBusy, thread):
                codex_adapter.run(provider, {"settings": settings, "instructions": "Check this lane"})
        exchange.assert_not_called()
        requests = [json.loads(line)["method"] for line in provider.stdin.getvalue().splitlines()]
        self.assertEqual(requests, ["initialize", "initialized", "thread/resume"])


if __name__ == "__main__":
    main()
