"""Immutable large-conflict sections and compact receiver repair against real Git custody."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock

from git_pin import HUB, PROJECT
sys.path.insert(0, str(PROJECT / "flow"))
from native_batch import BatchTargets


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


class CompositionRepair(unittest.TestCase):
    def fixture(self, root, size=1100 * 1024, paths=("large.txt", "other.txt")):
        repo = root / "repo"
        repo.mkdir()
        git(repo, "init", "-qb", "main")
        git(repo, "config", "user.name", "Fixture")
        git(repo, "config", "user.email", "fixture@localhost")
        context = "context\n" * (size // 8)
        def commit(label):
            git(repo, "add", ".")
            git(repo, "commit", "-qm", label)
            oid = git(repo, "rev-parse", "HEAD")
            git(repo, "update-ref", "refs/ascin/pins/" + oid, oid)
            return oid
        for path in paths:
            (repo/path).write_text("base\n" + context)
        base = commit("base")
        (repo/paths[0]).write_text("current\n" + context)
        for path in paths[1:]:
            (repo/path).write_text("current\n" + context)
        first = commit("first")
        git(repo, "switch", "-q", "--detach", base)
        for path in paths:
            (repo/path).write_text("incoming\n" + context)
        second = commit("second")
        git(repo, "switch", "-q", "main")
        # Selected main remains base; receiver never changes that branch.
        git(repo, "update-ref", "refs/heads/main", base)
        git(repo, "reset", "--hard", base)
        inputs = {"head":base,"serving":base,"members":[[base, first], [base, second]]}
        return repo, inputs, context

    def compose(self, repo, inputs, repairs=()):
        return subprocess.run([HUB,"compose-batch-source",repo,repo/".git"/"private.index"],
            input=json.dumps({**inputs,"repairs":list(repairs)}),text=True,capture_output=True)

    def section(self, repo, checkpoint, tracked_path, info, source_repository=None, **extra):
        payload = {"repository":str(source_repository or repo),"commit":checkpoint,
            "input":{"path":tracked_path,"offset":0,"length":32768,"blob":info["blob"],**extra}}
        return subprocess.run([HUB,"source-tool","read"],cwd=repo,input=json.dumps(payload),
            text=True,capture_output=True)

    def test_equivalent_member_patch_is_not_reapplied(self):
        with tempfile.TemporaryDirectory() as directory:
            repo, inputs, _ = self.fixture(Path(directory), size=80, paths=("large.txt",))
            base, reviewed = inputs["members"][0]
            # The same delta was already published in a composition commit,
            # but the original reviewed commit is not in canonical ancestry.
            (repo/"large.txt").write_text(git(repo, "show", reviewed + ":large.txt") + "\n")
            (repo/"unrelated").write_text("unrelated\n")
            git(repo, "add", ".")
            git(repo, "commit", "-qm", "earlier combined publication")
            head = git(repo, "rev-parse", "HEAD")
            git(repo, "update-ref", "refs/ascin/pins/" + head, head)
            inputs = {"head":head,"serving":base,"members":[[base,reviewed]]}
            result = self.compose(repo,inputs)
            self.assertEqual(result.returncode, 0, result.stderr)
            composed = json.loads(result.stdout)
            self.assertEqual(composed["kind"], "complete")
            self.assertEqual(git(repo,"rev-parse",composed["commit"]+"^{tree}"),
                             git(repo,"rev-parse",head+"^{tree}"))
            self.assertEqual(git(repo,"rev-parse","HEAD"),head)

    def test_large_multifile_compact_repair_receiver_and_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, inputs, context = self.fixture(root)
            result = self.compose(repo, inputs)
            self.assertEqual(result.returncode, 0, result.stderr)
            conflict = json.loads(result.stdout)
            self.assertEqual(conflict["kind"], "conflict")
            self.assertNotIn("commit", conflict)
            self.assertLess(len(result.stdout), 8192)
            self.assertEqual(self.compose(repo, inputs).stdout, result.stdout)
            git(repo, "switch", "-q", "--detach", conflict["checkpoint"])
            git(repo, "gc", "--prune=now")
            resolution = {"checkpoint":conflict["checkpoint"],"blobs":{},"edits":{}}
            retrieved = 0
            for path, info in conflict["files"].items():
                self.assertGreater(info["size"], 128 * 1024)
                read = self.section(repo, conflict["checkpoint"], path, info)
                self.assertEqual(read.returncode, 0, read.stderr)
                section = json.loads(read.stdout)
                retrieved += len(section["content"].encode())
                self.assertEqual(section["blob"], info["blob"])
                self.assertLessEqual(len(section["content"].encode()), 32768)
                for side in ("base", "current", "incoming"):
                    read = self.section(repo, conflict["checkpoint"], path, info, side=side, blob=info[side])
                    self.assertEqual(read.returncode, 0, read.stderr)
                resolution["blobs"][path] = info["blob"]
                resolution["edits"][path] = [{**info["sections"][0],"text":"combined current incoming\n"}]
                for bad in ({"blob":"0"*40},{"path":"unauthorized"},{"length":32769},{"offset":info["size"]+1}):
                    self.assertNotEqual(self.section(repo, conflict["checkpoint"], path, info, **bad).returncode, 0)
            self.assertEqual(retrieved, 65536)
            raw = json.dumps(resolution).encode()
            self.assertLess(len(raw), 4096)
            # Actual receiver consumes the registered artifact result, and re-creates private
            # indexes after replacement/restart rather than depending on a worker's checkout.
            coordinator = root/"coordinator"
            executable = coordinator/"artifacts"/("a"*64)
            executable.parent.mkdir(parents=True)
            executable.symlink_to(HUB)
            (coordinator/"journal.json").write_text(json.dumps({"pending":None,"selected":{"artifact_sha256":"a"*64}}))
            runtime = object.__new__(BatchTargets)
            runtime.coordinator, runtime.ledger, runtime.policy = coordinator, root/"ledger", {}
            runtime.git = Mock(repository=repo)
            runtime.git.head.return_value = inputs["head"]
            runtime.native = Mock()
            runtime.native.read_probe_artifact.return_value = raw
            runtime.open = Mock()
            artifact = {"invocation":"repair","sha256":hashlib.sha256(raw).hexdigest(),"size":len(raw)}
            record = {"checkpoint":conflict["checkpoint"],"artifact":artifact}
            batch = {"id":"batch","request":{"workflow_version":4},"proof":{"repairs":[record]}}
            invocation = {"main":inputs["head"],"previous":{"commit":inputs["serving"]},
                "members":[{"publication":{"base":a,"commit":b}} for a,b in inputs["members"]],
                "repairs":[record],"membership_sha256":"sealed"}
            fixed = runtime.compose("first", invocation, batch)
            replay = runtime.compose("lost-reply", invocation, batch)
            self.assertEqual(fixed, replay)
            self.assertEqual(fixed["kind"], "complete")
            for path in conflict["paths"]:
                content = subprocess.check_output(["git","-C",repo,"show",fixed["commit"]+":"+path],text=True)
                self.assertEqual(content, "combined current incoming\n" + context)
            # Stale checkpoint, path, blob and marker artifacts are rejected before a candidate.
            for altered in (
                {**resolution,"checkpoint":inputs["head"]},
                {**resolution,"blobs":{**resolution["blobs"],"large.txt":"0"*40}},
                {**resolution,"edits":{**resolution["edits"],"unauthorized":[]}},
                {**resolution,"edits":{**resolution["edits"],"large.txt":[{**conflict["files"]["large.txt"]["sections"][0],"text":"<<<<<<< unresolved\n"}]}},
            ):
                self.assertNotEqual(self.compose(repo, inputs, [altered]).returncode, 0)
            self.assertEqual(git(repo,"rev-parse","main"), inputs["head"])
            self.assertEqual(git(repo,"status","--porcelain"), "")

    def test_sections_use_enrolled_custody_from_shallow_invocation_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, inputs, _ = self.fixture(root, size=180*1024, paths=("large.txt",))
            conflict = json.loads(self.compose(repo, inputs).stdout)
            invocation = root/"invocation"
            invocation.mkdir()
            git(invocation, "init", "-q")
            git(invocation, "fetch", "--quiet", "--depth=1", str(repo),
                "refs/ascin/pins/"+conflict["checkpoint"])
            git(invocation, "checkout", "--quiet", "--detach", conflict["checkpoint"])
            retained = subprocess.run(["git", "-C", invocation, "show-ref", "--verify",
                "refs/ascin/pins/"+conflict["checkpoint"]], capture_output=True)
            self.assertNotEqual(retained.returncode, 0)
            info = conflict["files"]["large.txt"]
            for side in ("blob", "base", "current", "incoming"):
                section = self.section(invocation, conflict["checkpoint"], "large.txt", info,
                    source_repository=repo, side=side, blob=info[side])
                self.assertEqual(section.returncode, 0, section.stderr)
                self.assertEqual(json.loads(section.stdout)["blob"], info[side])

    def test_real_aggregate_budget_names_path_observed_limit_and_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            repo, inputs, _ = self.fixture(Path(directory),size=2300*1024)
            result = self.compose(repo, inputs)
            self.assertNotEqual(result.returncode, 0)
            for expected in ("path=other.txt", "retained-aggregate-bytes", "observed=", "limit=16777216", "Mediator"):
                self.assertIn(expected, result.stderr)
            self.assertFalse((repo/".git"/"private.index").exists())
            for base, commit in inputs["members"]:
                self.assertEqual(git(repo,"rev-parse","refs/ascin/pins/"+commit), commit)


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
