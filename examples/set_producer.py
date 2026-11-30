"""Produce a versioned packet for the selected consumer."""
import json
import sys
import time

request = json.load(sys.stdin)["input"]
time.sleep(request.get("hold_ms", 0) / 1000)
print(json.dumps({"text": request["text"], "format": 2}))
