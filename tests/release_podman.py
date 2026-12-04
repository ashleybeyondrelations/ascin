"""Offline checks for the operator-selected rootless Podman lane."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import release_podman_check as runner
import cargo_namespace as cargo
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "flow"))
from container_isolation import podman_namespace_options


class NestedContainerTests(unittest.TestCase):
    def test_image_requires_a_local_content_pin(self):
        with self.assertRaisesRegex(ValueError, "pinned"):
            runner.nested_container_tests({"podman_image":"ubuntu:latest"}, None, {}, [], 30)

    def test_rootful_engine_is_rejected_before_container_creation(self):
        calls = []
        def command(args, **kwargs):
            calls.append(args)
            return subprocess.CompletedProcess(args, 0, stdout="false\n")
        with patch.object(runner.os, "geteuid", return_value=1000), patch.object(runner.subprocess, "run", command):
            with self.assertRaisesRegex(ValueError, "rootless"):
                runner.nested_container_tests({"podman_image":"sha256:" + "a"*64}, None, {}, [], 30)
        self.assertTrue(all("--remote=false" in args for args in calls))
        self.assertFalse(any("run" in args for args in calls))

    def test_missing_enrollment_is_typed_unavailability(self):
        with self.assertRaises(runner.PodmanUnavailable) as caught:
            runner.nested_container_tests({}, None, {}, [], 30)
        self.assertEqual(caught.exception.reason, "image-not-enrolled")

    def test_engine_preflight_failures_are_typed(self):
        for error in (FileNotFoundError("podman"), PermissionError("podman"),
                      subprocess.CalledProcessError(1, ["podman"]),
                      subprocess.TimeoutExpired(["podman"], 30)):
            with self.subTest(error=type(error).__name__), \
                 patch.object(runner.os, "geteuid", return_value=1000), \
                 patch.object(runner.subprocess, "run", side_effect=error):
                with self.assertRaises(runner.PodmanUnavailable) as caught:
                    runner.nested_container_tests({"podman_image":"sha256:" + "a"*64}, None, {}, [], 30)
                self.assertEqual(caught.exception.reason, "engine-unavailable")

    def test_image_identity_mismatch_is_integrity_failure(self):
        def command(args, **kwargs):
            output = "true\n" if "info" in args else "sha256:" + "b"*64
            return subprocess.CompletedProcess(args, 0, stdout=output)
        with patch.object(runner.os, "geteuid", return_value=1000), \
             patch.object(runner.subprocess, "run", command):
            with self.assertRaisesRegex(ValueError, "different release image"):
                runner.nested_container_tests({"podman_image":"sha256:" + "a"*64}, None, {}, [], 30)

    def test_started_suite_failures_are_not_preflight_unavailability(self):
        image = "sha256:" + "a"*64
        container = "b"*64
        def command(args, **kwargs):
            output = ""
            if "{{.Host.Security.Rootless}}" in args:
                output = "true"
            elif "inspect" in args:
                output = image
            elif "{{.Store.GraphRoot}}" in args:
                output = "/storage"
            elif "mount" in args:
                output = "/storage/layer"
            elif "--cidfile" in args:
                Path(args[args.index("--cidfile") + 1]).write_text(container)
            return subprocess.CompletedProcess(args, 0, stdout=output)
        for stage in ("verify_runtime", "run_groups"):
            error = subprocess.CalledProcessError(1, [stage])
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as folder:
                archive = Path(folder) / "inputs.tar"
                archive.write_bytes(b"fixture")
                with patch.object(runner.os, "geteuid", return_value=1000), \
                     patch.object(runner.subprocess, "run", command), \
                     patch.object(runner, "WORK", "/work", create=True), \
                     patch.object(runner, "SOURCE", "/work/source", create=True), \
                     patch.object(runner, "podman_namespace_options", return_value=[], create=True), \
                     patch.object(runner, "verify_nested_container", create=True), \
                     patch.object(runner, "verify_runtime", create=True) as verify, \
                     patch.object(runner, "run_groups", create=True) as suite:
                    (verify if stage == "verify_runtime" else suite).side_effect = error
                    with self.assertRaises(subprocess.CalledProcessError) as caught:
                        runner.nested_container_tests({"podman_image":image}, archive, {}, [], 30)
                    self.assertIs(caught.exception, error)

    def test_only_enrolled_cargo_workers_omit_proc(self):
        with patch.object(cargo.subprocess, "check_output", return_value="/opt/rust"), \
             patch.object(cargo.shutil, "which", return_value="/usr/bin/cc"), \
             patch.dict(cargo.os.environ, {"CARGO_HOME":"/tmp/test-cargo"}, clear=True):
            self.assertIn("--proc", cargo.cargo_namespace(Path("/source"), Path("/target")))
            with patch.dict(cargo.os.environ, {"ASCIN_CARGO_PROCLESS":"1"}):
                args = cargo.cargo_namespace(Path("/source"), Path("/target"))
                self.assertNotIn("--proc", args)
                self.assertIn("/native-bin/rustc", args)
                self.assertIn("/native-bin/rustdoc", args)

    def test_only_required_sysctls_visible(self):
        options = podman_namespace_options()
        masks = set(next(arg for arg in options if arg.startswith("mask="))[5:].split(":"))
        self.assertIn("/proc/sys/net", masks)
        self.assertNotIn("/proc/sys/user/max_user_namespaces", masks)
        for name in ("overflowuid", "overflowgid"):
            path = "/proc/sys/kernel/" + name
            self.assertIn("type=bind,src=" + path + ",dst=" + path + ",ro", options)


if __name__ == "__main__":
    unittest.main()
