"""Call the local coordination API as an ordinary external process."""
import json
import os
import sys
import time
import uuid
from urllib.request import Request, urlopen


def call(base, path, payload=None):
    headers = {"Authorization": "Bearer " + os.environ["ASCIN_TOKEN"]}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    request = Request(base + path, data=body, headers=headers,
                      method="GET" if body is None else "PUT")
    with urlopen(request, timeout=15) as response:
        return json.load(response)


def main(base):
    definitions = {tool["id"]: tool for tool in call(base, "/tools")}
    registry = call(base, "/registry")
    binding = next(entry for entry in registry["bindings"]
                   if entry["receiver"] == "ascin.coordination"
                   and entry["job_type"] == "ascin.maintenance.v1")
    job = call(base, "/jobs/" + uuid.uuid4().hex,
               {"receiver": binding["receiver"], "job_type": binding["job_type"]})
    print("Maintenance job:", json.dumps(job), flush=True)
    for key in ("coordination.check.v1", "coordination.build.v1"):
        tool = definitions[key]
        path = "/invocations/" + uuid.uuid4().hex
        receipt = call(base, path, {"job": job["id"], "tool": tool["id"]})
        print(f"{tool['description']} {path}", flush=True)
        while receipt["state"] in ("queued", "running"):
            time.sleep(0.25)
            receipt = call(base, path)
        print(json.dumps(receipt), flush=True)
        if receipt["state"] != "succeeded":
            raise SystemExit(1)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python build.py http://127.0.0.1:PORT")
    main(sys.argv[1].rstrip("/"))
