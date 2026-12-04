"""Enroll the isolated batch receivers' real Flow runtimes and scoped test inbox."""
import json
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"flow"))
from ascin_flow import digest
from enroll import credential
from leased_case_worker import VERIFY_FLOW_REQUEST
import originating_thread as thread
from runtime_install import Installer, atomic_record, package


def systemctl(*args, check=True):
    return subprocess.run(["systemctl","--user","--no-ask-password",*args],check=check,
                          capture_output=True,timeout=45)


def enroll_runtime(stack, root, host, side, core, repo, base, rehearsal, nested):
    selected = core.call("GET","/hub")
    runtime = host/"flow"/"runtime"
    runtime.mkdir(mode=0o700,parents=True,exist_ok=True)
    identity = {"hub":selected["hub"], "root":str(runtime),
                "unit":"ascin-vm-case-flow-"+digest(str(runtime))[:20]+".service"}
    package_ref = package(repo,base,runtime/"versions")
    env = {"ASCIN_FLOW_RUNTIME_STATUS":str(runtime/"health.json")}
    selected_route = runtime/"current"/"patch-maintenance.json"
    command = [sys.executable,"-B",runtime/"current"/"ascin_flow.py",core.url,"flow"]
    if side=="production":
        command.extend([root/"flow.sqlite",selected_route,"--automatic-disposable","--batch-delivery"])
        env["ASCIN_BATCH_REHEARSAL_PROFILE"] = str(rehearsal)
    else:
        # The ordinary installer provisions the result inbox and the scoped identities
        # before the enrolled Flow starts observing cases on this disposable hub.
        keys = runtime/"credentials"
        config = {"host":str(host),"hub":selected["hub"],"answer":"Continue the isolated fixture.",
                  "nested_flow":str(nested),
                  "verification":{"brief":VERIFY_FLOW_REQUEST, "expected":[["Scoper","clarification"]],
                                  "runtime":{"root":str(runtime),"unit":identity["unit"]}}}
        atomic_record(runtime/"enrollment.json",{"core":core.url,"token_file":str(host/"service.token"),
                      "credentials":str(keys),"profile":{"disposable_callback":config, "automatic_disposable":True,
                      "native_receiver":json.loads(nested.read_text())["native_receiver"]},
                      "definition":"patch-maintenance.json"},private=True)
        folder = host/"flow"/thread.DISPOSABLE_SETUP
        inbox_unit = "ascin-disposable-inbox-"+digest(str(folder))[:16]+".service"
        manager = Path(os.environ.get("XDG_CONFIG_HOME",Path.home()/".config"))/"systemd/user"
        def cleanup_inbox():
            if (manager/inbox_unit).is_file():
                systemctl("stop",inbox_unit)
                if systemctl("is-enabled",inbox_unit,check=False).returncode==0:
                    disabled = systemctl("disable",inbox_unit,check=False)
                    if systemctl("is-enabled",inbox_unit,check=False).returncode==0:
                        disabled.check_returncode()
                (manager/inbox_unit).unlink()
                systemctl("daemon-reload")
        stack.callback(cleanup_inbox)
        keys.mkdir(mode=0o700,exist_ok=True)
        # The driver reads scoped credentials into its own environment just before
        # exec. Unit definitions and command lines contain no token values.
        for participant in ("flow-route","flow-receiver"):
            credential(keys,participant)
        command.extend([host/"flow"/"scheduler.sqlite",selected_route,"--automatic-disposable"])
        command = [sys.executable,"-B",Path(__file__).resolve(),keys,*command]
    unit = identity["unit"]
    unit_file = runtime/unit
    # Keep scoped receiver credentials out of the systemd unit definition.
    def arg(value):
        return json.dumps(str(value).replace("%","%%").replace("$","$$"))
    unit_file.write_text("[Unit]\nDescription=Isolated batch Flow\n[Service]\nUMask=0077\n"+
                         "StandardOutput=append:"+str(runtime/"service.log")+"\nStandardError=inherit\n"+
                         "ExecStart="+" ".join(arg(item) for item in command)+"\n"+
                         "".join("Environment="+arg(key+"="+value)+"\n" for key,value in env.items()))
    systemctl("link","--runtime",str(unit_file))
    stack.callback(systemctl,"disable","--runtime",unit,check=False)
    stack.callback(systemctl,"stop",unit,check=False)
    installer = Installer(runtime,unit,selected["hub"])
    return identity, lambda:installer.activate("rehearsal-baseline",package_ref["sha256"],
                                               selected["generation"],fresh=True)


if __name__=="__main__":
    keys, executable, *args = sys.argv[1:]
    env = os.environ.copy()
    from nested_fixture import TOKENS
    for name,participant in TOKENS.items():
        env[name] = (Path(keys)/participant).read_text().strip()
    os.execve(executable,[executable,*args],env)
