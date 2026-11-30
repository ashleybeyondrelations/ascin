"""Accept only the packet format implemented by this revision."""
import json
import sys

packet = json.load(sys.stdin)["input"]
if packet["format"] != 2:
    raise ValueError("unexpected producer packet format")
print(json.dumps({"text": packet["text"], "accepted_format": 2}))
