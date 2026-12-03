"""Publish a reviewed disposable utility through Ascin's existing tool lifecycle."""
import subprocess
import tempfile
from pathlib import Path
from urllib.error import HTTPError

from ascin_flow import digest, encode


RECEIVER = "ascin.coordination"
REGISTER = "registry.register.v1"
PENDING = ("queued", "running", "waiting", "handoff", "remote-queued", "remote-running")


class Enrollment:
    def __init__(self, manager, tester, key):
        self.manager = manager
        self.tester = tester
        self.key = Path(key).resolve(strict=True)

    @staticmethod
    def job(client, job, kind):
        client.call("PUT", "/jobs/"+job, {"receiver":RECEIVER, "job_type":kind})

    @staticmethod
    def invoke(client, ident, job, tool, inputs):
        receipt = client.call("PUT", "/invocations/"+ident, {"job":job, "tool":tool, "input":inputs})
        if receipt["state"] in PENDING:
            return None
        if receipt["state"] != "succeeded":
            raise ValueError(f"{tool} failed: {receipt.get('detail') or receipt['state']}")
        return receipt

    def signature(self, approval):
        try:
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder)/"approval"
                path.write_text(encode(approval), encoding="utf-8")
                return subprocess.check_output(
                    ["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", self.key, "-in", path],
                    timeout=5, stderr=subprocess.PIPE).hex()
        except (OSError, subprocess.SubprocessError) as error:
            raise ValueError("The enrolled utility signer could not sign this activation.") from error

    def advance(self, case):
        try:
            proposal = self.manager.call("GET", "/resolve/batch-utility-proposals/"+case)
        except HTTPError as error:
            if error.code == 404:
                return None
            raise
        definition = proposal["definition"]
        tool = definition["id"]
        catalog = self.manager.call("GET", "/resolve/batch-utilities")
        prefix = "enroll-utility-" + digest([case, proposal["check_receipt"]])[:26]
        author, validation, deploy = (prefix+"-"+name for name in ("author", "test", "deploy"))
        revision = prefix+"-publish"
        if tool in catalog:
            implementation = catalog[tool]["implementation"]
            if implementation["revision"] != revision or implementation["commit"] != proposal["commit"]:
                raise ValueError("the selected utility does not match this case's reviewed revision")
            return implementation
        self.job(self.manager, author, "ascin.development.v1")
        if not self.invoke(self.manager, prefix+"-define", author, "tool.define.v1", definition):
            return None
        if not self.invoke(self.manager, revision, author, "tool.publish.v1",
                           {"tool":tool, "candidate":proposal["check_receipt"]}):
            return None
        tester = self.tester.call("GET", "/registry")["participant"]
        self.manager.call("PUT", f"/handoffs/{revision}/{tester}", {})
        self.job(self.tester, validation, "ascin.testing.v1")
        check = {"kind":"tool-check", "id":tool, "definition":proposal["check"]}
        self.manager.call("PUT", "/grants/"+prefix+"-check", {"recipient":tester, "job":validation,
                          "tool":REGISTER, "input":check, "single_use":True})
        if not self.invoke(self.tester, prefix+"-register-check", validation, REGISTER, check):
            return None
        if not self.invoke(self.tester, prefix+"-validate", validation, "tool.check.v1", {"revision":revision}):
            return None

        bindings = self.manager.call("GET", "/tool-bindings/"+RECEIVER)
        selected = next((binding for binding in bindings if binding["tool"] == tool), None)
        if selected is None:
            self.job(self.manager, deploy, "ascin.tool-release.v1")
            activation = prefix+"-activate"
            approval = {"action":"tool.activate.v1", "invocation":activation, "receiver":RECEIVER, "tool":tool,
                        "revision":revision, "commit":proposal["commit"], "expected_generation":0}
            if not self.invoke(self.manager, activation, deploy, "tool.activate.v1",
                               {"revision":revision, "expected_generation":0, "signature":self.signature(approval)}):
                return None
        elif selected["revision"] != revision:
            raise ValueError("a different utility revision is selected; enroll it or use a new utility version")

        exposure = {"kind":"consumer-role", "id":tool, "definition":{
            "tool":tool, "receiver":RECEIVER, "purpose":definition["description"]}}
        if not self.invoke(self.manager, prefix+"-expose", author, REGISTER, exposure):
            return None
        return self.manager.call("GET", "/resolve/batch-utilities")[tool]["implementation"]
