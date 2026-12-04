"""Exercise a fresh release compile, exact binary references and complete classification."""
from contextlib import chdir
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cargo_namespace import cargo_namespace
import release_vm_check as release

release.cargo_namespace = cargo_namespace


class ReleaseRuntimeTests(unittest.TestCase):
    def test_native_candidate_binds_its_binary_and_leaves_no_unused_vm_dependency(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "candidate"
            (source / "src").mkdir(parents=True)
            (source / "tests").mkdir()
            (source / "Cargo.toml").write_text('[package]\nname="fixture"\nversion="1.0.0"\nedition="2021"\n')
            (source / "src/main.rs").write_text('fn main() { println!("candidate") }\n#[test] fn unit() {}\n')
            policy = {"version":1, "targets":{"bin:fixture":{"default":"native"},
                                              "test:behavior":{"tests":{"actual_binary":"native"}}}}
            (source / release.POLICY).write_text(json.dumps(policy))
            (source / "tests/behavior.rs").write_text("""
                #[test] fn actual_binary() {
                    assert!(std::env::var("ASCIN_TOKEN").is_err());
                    let run = std::process::Command::new(env!("CARGO_BIN_EXE_fixture")).output().unwrap();
                    assert_eq!(run.stdout, b"candidate\\n");
                }
            """)
            with chdir(source):
                subprocess.run(["cargo", "generate-lockfile", "--offline"], check=True)
                subprocess.run(["git", "init", "-q"], check=True)
                subprocess.run(["git", "add", "."], check=True)
                subprocess.run(["git","-c","user.name=Fixture","-c","user.email=fixture@example.invalid",
                                "-c","commit.gpgsign=false","commit","-qm","native release fixture"], check=True)
                commit = subprocess.check_output(["git","rev-parse","HEAD"], text=True).strip()
                from unittest.mock import patch
                with patch.dict("os.environ", {"ASCIN_TOKEN":"controller-only"}):
                    proof = release.check_release({}, "fixture", commit, ["test","--locked"])
            self.assertEqual(proof["commit"], commit)
            self.assertEqual(proof["completed"], {"native":2,"docker":0,"container-userns":0,"vm":0})
            self.assertEqual(len(proof["binaries"]["target/debug/fixture"]), 64)
            self.assertIsNone(proof["vm_image_sha256"])
            self.assertIsNone(proof["docker_image"])

    def test_discovery_and_policy_must_agree(self):
        with self.assertRaisesRegex(ValueError, "unclassified"):
            release.classify("test:fixture", ["first","added"], {"tests":{"first":"native"}})
        with self.assertRaisesRegex(ValueError, "missing from"):
            release.classify("test:fixture", ["first"], {"tests":{"first":"native","removed":"vm"}})

    def test_timeout_reports_the_last_application_diagnostic(self):
        def stuck(argv, stdout, **kwargs):
            stdout.write(b"waiting for service response")
            raise subprocess.TimeoutExpired(argv, 30)
        with self.assertRaisesRegex(TimeoutError, "waiting for service response"):
            release.run_groups(stuck, [("target/debug/harness", ["required"])], 30)

    def test_zero_matches_or_ignored_tests_cannot_produce_a_pass(self):
        def skipped(argv, stdout, **kwargs):
            stdout.write(b"test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 1s\n")
            return subprocess.CompletedProcess(argv, 0)
        with self.assertRaisesRegex(RuntimeError, "failed to prove"):
            release.run_groups(skipped, [("target/debug/harness", ["required"])], 30)


if __name__ == "__main__":
    unittest.main()
