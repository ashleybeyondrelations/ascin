"""Install periodic bounded data retirement for one nominated launcher host."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys


def quote(value):
    return '"' + str(value).replace('\\', '\\\\').replace('"', '\\"').replace('%', '%%') + '"'


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("host", type=Path)
    cli.add_argument("--source", type=Path, required=True)
    cli.add_argument("--writer", action="append", default=[])
    args = cli.parse_args()
    host, source = args.host.resolve(strict=True), args.source.resolve(strict=True)
    config = json.loads((host / "host.json").read_text())
    if Path(config["repository"]).resolve() != source:
        raise ValueError("host belongs to a different source repository")
    name = "ascin-data-maintenance-" + hashlib.sha256(str(host).encode()).hexdigest()[:16]
    directory = Path.home() / ".config/systemd/user"
    directory.mkdir(parents=True, exist_ok=True)
    command = [sys.executable, "-B", source / "src/runtime_maintenance.py", host, "--source", source, "--automatic"]
    for writer in args.writer:
        command.extend(("--writer", writer))
    (directory / (name + ".service")).write_text(
        "[Unit]\nDescription=Bounded Ascin data retirement\n[Service]\nType=oneshot\nUMask=0077\n"
        "TimeoutStartSec=1800\nExecStart=" + " ".join(map(quote, command)) + "\n")
    (directory / (name + ".timer")).write_text(
        "[Unit]\nDescription=Reconcile Ascin data retirement\n[Timer]\nOnBootSec=5min\n"
        "OnUnitActiveSec=5min\nRandomizedDelaySec=30\n[Install]\nWantedBy=timers.target\n")
    subprocess.run(["systemctl", "--user", "daemon-reload"], check=True)
    subprocess.run(["systemctl", "--user", "enable", "--now", name + ".timer"], check=True)
    print(json.dumps({"timer": name + ".timer", "host": str(host)}))


if __name__ == "__main__":
    main()
