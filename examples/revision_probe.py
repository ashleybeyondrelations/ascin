"""Example implementation of the ascin revision probe contract."""
import json
import sys
import time

request = json.load(sys.stdin)["input"]
time.sleep(request.get("hold_ms", 0) / 1000)
print(json.dumps({"text": request["text"], "revision": 2}))
