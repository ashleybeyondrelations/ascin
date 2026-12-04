"""Exercise a fresh release compile, exact binary references and complete classification."""
from contextlib import chdir
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cargo_namespace import cargo_namespace
import release_vm_check as release
import release_podman_check as podman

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

    def nested_checks(self, groups, error=None):
        with patch.object(release, "PodmanUnavailable", podman.PodmanUnavailable, create=True), \
             patch.object(release, "nested_container_tests", return_value="sha256:image",
                          side_effect=error, create=True) as container, \
             patch.object(release, "vm_tests") as vm:
            try:
                result = release.run_nested_checks({}, groups, "slot", "archive", {"binary":"digest"}, 30)
            except Exception:
                vm.assert_not_called()
                raise
            return result, container, vm

    def groups(self, preferred=True, required=False, vm=False):
        groups = {lane: [] for lane in release.POLICY_LANES}
        for lane, enabled in ((release.PODMAN_FIRST, preferred), ("container-userns", required), ("vm", vm)):
            if enabled:
                groups[lane].append(("target/" + lane, ["check"]))
        return groups

    def test_preferred_nested_checks_use_podman_first(self):
        groups = self.groups()
        preferred = list(groups[release.PODMAN_FIRST])
        (image, fallback), container, vm = self.nested_checks(groups)
        self.assertEqual(image, "sha256:image")
        self.assertIsNone(fallback)
        self.assertEqual(container.call_args.args[3], preferred)
        self.assertEqual(groups["container-userns"], preferred)
        self.assertEqual(groups["vm"], [])
        vm.assert_not_called()

    def test_only_typed_preflight_unavailability_selects_vm(self):
        groups = self.groups(vm=True)
        expected = groups["vm"] + groups[release.PODMAN_FIRST]
        (image, fallback), container, vm = self.nested_checks(
            groups, podman.PodmanUnavailable("nested-userns-unavailable"))
        self.assertIsNone(image)
        self.assertEqual(fallback, {"from":"container-userns", "reason":"nested-userns-unavailable"})
        self.assertEqual(groups["container-userns"], [])
        self.assertEqual(vm.call_args.args[4], expected)

    def test_suite_and_integrity_errors_never_fall_back(self):
        for error in (RuntimeError("suite failed"), ValueError("image differs"),
                      subprocess.CalledProcessError(1, ["suite"]), TimeoutError("suite deadline")):
            with self.subTest(error=type(error).__name__), \
                 patch.object(release, "vm_tests") as vm:
                groups = self.groups()
                with self.assertRaises(type(error)):
                    self.nested_checks(groups, error)
                self.assertEqual(groups["vm"], [])
                vm.assert_not_called()

    def test_strict_container_lane_never_falls_back_even_when_mixed(self):
        for preferred in (False, True):
            groups = self.groups(preferred=preferred, required=True)
            with self.subTest(preferred=preferred), self.assertRaises(podman.PodmanUnavailable):
                self.nested_checks(groups, podman.PodmanUnavailable("engine-unavailable"))
            self.assertEqual(groups["vm"], [])

    def test_existing_vm_lane_does_not_require_podman(self):
        groups = self.groups(preferred=False, vm=True)
        result, container, vm = self.nested_checks(groups)
        self.assertEqual(result, (None, None))
        container.assert_not_called()
        vm.assert_called_once()

    def test_policy_accepts_preferred_lane_and_keeps_strict_assignments(self):
        self.assertEqual(release.classify("test:fixture", ["nested", "strict"], {
            "default":release.PODMAN_FIRST, "tests":{"strict":"container-userns"}}),
            {"nested":release.PODMAN_FIRST, "strict":"container-userns"})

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
