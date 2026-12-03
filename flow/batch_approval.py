"""Approve the current draft of a batch job with the existing operator authority."""
import argparse
import json
import os
from pathlib import Path

from ascin_flow import Client, batch_definitions, digest
from native_batch import CanonicalGit
from native_receiver import identifier


def approve(core, canonical, job, hub):
    draft = core.call("GET", "/batch-jobs/" + identifier(job))
    serving = core.call("GET", "/hub")
    if serving.get("hub") != hub:
        raise ValueError("approval is configured for a different production hub")
    if draft["attempt"]:
        return core.call("GET", "/production-batches/" + identifier(draft["attempt"]))
    if not draft["issues"]:
        raise ValueError("the batch draft is empty")
    head = canonical.head()
    if (not serving.get("release") or serving.get("draining")
            or type(serving.get("generation")) is not int):
        raise ValueError("approval requires the serving production hub and its confirmed release")
    request = {"batch_job": job, "revision": draft["revision"], "issues": draft["issues"],
               "expected_main": head, "expected_generation": serving["generation"],
               "expected_release": serving["release"],
               "definition": digest(batch_definitions()[0])}
    attempt = "approved-batch-" + digest(request)[:36]
    return core.call("PUT", "/production-batches/" + attempt, request)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", help="batch job number")
    args = parser.parse_args()
    config = json.loads(Path(os.environ["ASCIN_BATCH_APPROVAL_CONFIG"]).read_text())
    core = Client(config["production_core"], os.environ["ASCIN_TOKEN"])
    repo = CanonicalGit(config["repository"], config["canonical_remote"])
    batch = approve(core, repo, args.job, config["production_hub"])
    print(json.dumps({"attempt": batch["id"], "stage": batch["stage"], "approval": batch["request"]},
                     indent=2))


if __name__ == "__main__":
    main()
