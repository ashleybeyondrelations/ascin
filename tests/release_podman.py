"""Offline checks for the operator-selected rootless Podman lane."""
from pathlib import Path
import subprocess
import sys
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
