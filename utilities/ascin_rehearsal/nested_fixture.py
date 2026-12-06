"""Bootstrap and launch a fixture-only Flow against existing isolated services."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit

from ascin_flow import Client
from runtime_install import read

import runtime_install
HERE = Path(runtime_install.__file__).resolve().parent
TOKENS = {
    "ASCIN_FLOW_TOKEN":"flow-route", "ASCIN_RECEIVER_TOKEN":"flow-receiver",
    "ASCIN_FLOW_COMPILER_TOKEN":"flow-compile", "ASCIN_FLOW_DELIVERY_TOKEN":"flow-native-delivery",
    "ASCIN_DISPOSABLE_APPROVER_TOKEN":"flow-disposable-approver",
}


class NestedFixture:
    """Local host configuration, never supplied by a Tester program."""
    def __init__(self, path):
        path = Path(path).resolve(strict=True)
        self.root = path.parent
        if self.root.stat().st_mode & 0o077 or path.stat().st_mode & 0o077:
            raise ValueError("nested fixture profile and root must be private")
        self.profile = read(path)
        required = {"core", "hub", "host", "credentials", "state", "definition", "native_receiver", "targets"}
        if set(self.profile) != required:
            raise ValueError("nested fixture requires an explicit isolated host and delivery profile")
        url = urlsplit(self.profile["core"])
        if (url.scheme != "http" or url.hostname != "127.0.0.1" or url.username or url.password
                or url.path or url.query or url.fragment):
            raise ValueError("nested fixture requires an exact local Core URL")
        self.core = self.profile["core"]
        self.host = self.local(self.profile["host"], exists=True)
        self.keys = self.local(self.profile["credentials"])
        self.state = self.local(self.profile["state"])
        self.definition = self.local(self.profile["definition"], exists=True)
        route = read(self.definition)
        if (route.get("batch_placement") or route["steps"].get("Deploy", {}).get("operation") != "maintenance.deploy.v1"):
            raise ValueError("nested fixtures require an individual disposable-only Flow route")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,63}", self.profile["native_receiver"]):
            raise ValueError("invalid nested native receiver")
        targets = self.profile["targets"]
        if not isinstance(targets, dict) or set(targets) != {"disposable", "baseline"}:
            raise ValueError("nested delivery requires two explicit isolated target hosts")
        hosts = [self.host] + [self.local(targets[side], exists=True) for side in ("disposable", "baseline")]
        if len(set(hosts)) != 3 or any(a.is_relative_to(b) for a in hosts for b in hosts if a != b):
            raise ValueError("nested Core and delivery targets must be separate isolated hosts")
        identities = [read(host/"host.json") for host in hosts]
        if len({identity["hub_id"] for identity in identities}) != 3:
            raise ValueError("nested fixture targets must have independent Core identities")
        if self.core != "http://127.0.0.1:"+str(identities[0]["port"]):
            raise ValueError("nested fixture URL does not match its local host")
        # Repositories are also constrained: a nominal child host cannot refer to
        # the operator's production checkout through its host metadata.
        for identity in identities:
            self.local(identity["repository"], exists=True)

    def local(self, value, *, exists=False):
        path = (self.root/value).resolve(strict=exists)
        if path == self.root or not path.is_relative_to(self.root):
            raise ValueError("nested fixture paths must remain inside its isolated root")
        return path

    def token(self, name):
        path = self.local(self.keys/name, exists=True)
        if path.stat().st_mode & 0o077 or not path.read_text().strip():
            raise ValueError("nested fixture credentials must be private and nonempty")
        return path.read_text().strip()

    def serving(self, core):
        state = core.call("GET", "/hub")
        if state["hub"] != self.profile["hub"] or state["draining"]:
            raise ValueError("nested fixture Core is not the nominated serving hub")
        return state

    def fingerprint(self):
        """Pin effective local policy references; never read credential contents."""
        from ascin_flow import digest
        hosts = [self.host] + [self.local(self.profile["targets"][side],exists=True)
                               for side in ("disposable", "baseline")]
        return digest({"profile":self.profile, "definition":read(self.definition),
                       "hosts":[read(host/"host.json") for host in hosts]})

    def ready(self):
        # Prove actual identities and current authority through scoped read APIs.
        clients = {name:Client(self.core, self.token(name)) for name in TOKENS.values()}
        receiver = self.profile["native_receiver"]
        expected = {"flow-route":("flow","monitor.v1"),
                    "flow-compile":("ascin.coordination","compile.v1"),
                    "flow-native-delivery":(receiver,"monitor.v1"),
                    "flow-disposable-approver":(receiver,"monitor.v1")}
        for name,(target,role) in expected.items():
            identity = clients[name].call("GET", "/registry")
            roles = identity.get("agent_roles", [])
            if (identity.get("participant") != name or identity.get("receiver") != target
                    or len(roles) != 1 or roles[0].get("id") != role):
                raise ValueError("nested fixture credential has the wrong Core identity: "+name)
            if name == "flow-compile" and not any(tool.get("id") == "coordination.preflight-build.v1"
                                                 for tool in roles[0].get("tools", [])):
                raise ValueError("nested fixture compiler capability is unavailable")
        state = self.serving(clients["flow-route"])
        from time import time
        grants = clients["flow-native-delivery"].call("GET", "/grants")
        for tool in ("observe", "release-disposable", "inspect-migration", "rehearse-migration"):
            if not any(grant["recipient"] == "flow-native-delivery" and grant["tool"] == "maintenance."+tool+".v1"
                       and grant.get("job") in (None,"flow-deployment") and grant.get("input") is None
                       and not grant.get("revoked_by") and not grant.get("used_by")
                       and not grant.get("single_use")
                       and (grant.get("expires") is None or grant["expires"] > time()) for grant in grants):
                raise ValueError("nested fixture native grant is unavailable: "+tool)
        managers = clients["flow-disposable-approver"].call("GET", "/grant-managers")
        for tool,role,target in (("case.publish.v1","implementer.flow.v1","ascin.coordination"),
                                 ("maintenance.deploy.v1","monitor.v1",receiver)):
            if not any(manager["participant"] == "flow-disposable-approver" and manager["tool"] == tool
                       and manager["role"] == role and manager["receiver"] == target
                       and manager.get("active") is True and manager.get("input") is None
                       and manager.get("registration_kind") is None for manager in managers):
                raise ValueError("nested fixture delegated authority is unavailable: "+tool)
        selected = None
        for name, credential in (("flow","flow-receiver"),(receiver,receiver)):
            native = Client(self.core+"/receivers/"+name, self.token(credential))
            revisions = native.call("GET", "/connectors")
            selected = next((revision for revision in revisions
                             if revision["serving"] == revision["revision"]), None)
            if (not selected or selected["revoked"] or not selected["connected"] or not selected["reported_site"]
                    or selected.get("healthy") is not True or not selected.get("confirmation")):
                raise TimeoutError("nested fixture receiver is unavailable: "+name)
        return {"hub":state["hub"], "generation":state["generation"], "release":state["release"],
                "native_receiver":receiver, "revision":selected["revision"], "ready":True}

    def reconcile(self, admin):
        if admin.url != self.core:
            raise ValueError("nested fixture bootstrap belongs to a different Core")
        self.serving(admin)
        from enroll import reconcile_profile
        result = reconcile_profile(admin,self.keys,read(self.definition),{
            "native_receiver":self.profile["native_receiver"], "automatic_disposable":True})
        self.ready()
        return result

    def launch(self, *, once=False):
        self.ready()
        # In particular, never inherit ASCIN_TOKEN or native host control tokens.
        env = {"PATH":"/usr/bin:/bin", "HOME":str(Path.home()),
               **{variable:self.token(name) for variable,name in TOKENS.items()}}
        command = [sys.executable,"-B",str(HERE/"ascin_flow.py"),self.core,"flow",str(self.state),
                   str(self.definition),"--automatic-disposable"]
        if once:
            command.append("--once")
        self.state.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        return subprocess.Popen(command,env=env)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile",type=Path)
    parser.add_argument("--bootstrap-token-file",type=Path)
    parser.add_argument("--once",action="store_true")
    args = parser.parse_args()
    fixture = NestedFixture(args.profile)
    if args.bootstrap_token_file:
        # Explicit CLI/bootstrap use only; no admin authority enters Flow.
        token = fixture.local(args.bootstrap_token_file, exists=True)
        if token.stat().st_mode & 0o077:
            raise ValueError("nested bootstrap credential must be private")
        fixture.reconcile(Client(fixture.core,token.read_text().strip()))
    return fixture.launch(once=args.once).wait()


if __name__ == "__main__":
    sys.exit(main())
