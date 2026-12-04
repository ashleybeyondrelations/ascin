"""Publish a reviewed disposable utility through Ascin's existing tool lifecycle."""
import fcntl
import hashlib
import subprocess
import tempfile
from pathlib import Path
from urllib.error import HTTPError

from ascin_flow import digest, encode


RECEIVER = "ascin.coordination"
REGISTER = "registry.register.v1"
PENDING = ("queued", "running", "waiting", "handoff", "remote-queued", "remote-running")
DISPOSABLE_VALIDATOR = "disposable-utility-validator"


class EnrollmentUnavailable(TimeoutError):
    """A configured service can be retried without changing the reviewed request."""


def provision_disposable(host, admin, selected):
    """Reconcile utility signing and independent validation on the selected disposable Core."""
    from disposable_setup import host_config
    from enroll import enroll_utility_tester

    host_config(admin.url, {"host":host, "hub":selected["hub"]}, admin)
    root = host/"flow"/"utility-enrollment"
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    if root.resolve() != root or root.stat().st_mode & 0o077:
        raise ValueError("disposable utility credentials require private host-local storage")
    key, public = root/"approval.pem", root/"approval.pub"
    with (root/"provision.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not key.exists():
            if public.exists():
                raise ValueError("disposable utility signer is missing its original private key")
            with tempfile.TemporaryDirectory(dir=root) as folder:
                staged = Path(folder)/"signer"
                subprocess.run(["openssl","genpkey","-algorithm","Ed25519","-out",staged], check=True, timeout=5)
                staged.chmod(0o600)
                staged.replace(key)
        if key.is_symlink() or key.stat().st_mode & 0o077:
            raise ValueError("disposable utility approval key must be private")
        expected = subprocess.check_output(["openssl","pkey","-in",key,"-pubout"], timeout=5)
        if not public.exists():
            with tempfile.TemporaryDirectory(dir=root) as folder:
                staged = Path(folder)/"public"
                staged.write_bytes(expected)
                staged.replace(public)
        if public.is_symlink() or public.read_bytes() != expected:
            raise ValueError("disposable utility signing trust differs from its original key")
        observed = admin.call("GET", "/hub")
        if observed["draining"] or any(observed[name] != selected[name] for name in ("hub", "generation", "release")):
            raise TimeoutError("disposable selection changed during utility setup")
        if observed.get("tool_approval_sha256") != hashlib.sha256(expected).hexdigest():
            raise ValueError("serving disposable Core did not confirm the utility approval key")
        tester = enroll_utility_tester(admin.url, root, admin, name=DISPOSABLE_VALIDATOR)
    return Enrollment(admin, tester, key)


def prepare_registry(host, admin, selected, checks):
    """Reconcile and attest only the validator operations approved for this reservation."""
    enrollment = provision_disposable(host, admin, selected)
    job = "disposable-registry-" + digest([host.name, checks])[:28]
    enrollment.job(enrollment.tester, job, "ascin.testing.v1")
    grants = []
    for check in checks:
        registration = {"kind":"tool-check", **check}
        grant = job + "-" + digest(registration)[:14]
        admin.call("PUT", "/grants/"+grant, {"recipient":DISPOSABLE_VALIDATOR, "job":job,
                   "tool":REGISTER, "input":registration, "single_use":True})
        grants.append(grant)
    trusted = admin.call("GET", "/hub")
    if trusted["draining"] or any(trusted[key] != selected[key] for key in ("hub", "release", "generation")):
        raise EnrollmentUnavailable("disposable selection changed during utility enrollment")
    return {"hub":trusted["hub"], "generation":trusted["generation"], "validator":DISPOSABLE_VALIDATOR,
            "signer_sha256":trusted["tool_approval_sha256"], "job":job, "grants":grants,
            "operations_sha256":digest(checks)}


class Enrollment:
    def __init__(self, manager, tester, key):
        self.manager = manager
        self.tester = tester
        configured = Path(key)
        # The protected directory must exist, but a temporarily missing signer
        # file must not prevent Flow from loading its durable waiting children.
        configured.parent.resolve(strict=True)
        self.key = configured.resolve(strict=False)
        if self.key.exists() and not self.key.is_file():
            raise ValueError("utility approval signer must be a file")

    @staticmethod
    def job(client, job, kind):
        client.call("PUT", "/jobs/"+job, {"receiver":RECEIVER, "job_type":kind})

    @staticmethod
    def invoke(client, ident, job, tool, inputs):
        receipt = client.call("PUT", "/invocations/"+ident, {"job":job, "tool":tool, "input":inputs})
        if receipt["state"] in PENDING:
            return None
        if receipt["state"] != "succeeded":
            raise ValueError(f"{tool} invocation {ident} failed: {receipt.get('detail') or receipt['state']}")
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
            raise EnrollmentUnavailable(
                "The enrolled utility signer is temporarily unavailable for activation "
                + approval["invocation"] + ". Retrying the same reviewed revision; "
                "restore the configured signer if this persists.") from error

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
