"""Offline native toolchain namespace. All writable paths belong to one invocation."""
import os
from pathlib import Path
import shutil
import subprocess


def cargo_namespace(source, target, *, source_path="/source", target_path="/target",
                    writable_source=True, writable_target=True):
    toolchain = Path(subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()).resolve()
    registry = Path(os.environ["CARGO_HOME"]).resolve() / "registry"
    compiler = Path(shutil.which("cc") or "/usr/bin/cc").resolve()
    args = ["/usr/bin/bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
            "--ro-bind", "/usr", "/usr", "--symlink", "usr/bin", "/bin", "--symlink", "usr/lib", "/lib",
            "--symlink", "usr/lib64", "/lib64", "--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp",
            "--dir", "/home/build", "--dir", "/cargo", "--ro-bind", str(registry), "/cargo/registry",
            "--ro-bind", str(toolchain), "/rust",
            "--bind" if writable_source else "--ro-bind", str(source), source_path,
            "--bind" if writable_target else "--ro-bind", str(target), target_path,
            "--chdir", source_path, "--setenv", "HOME", "/home/build", "--setenv", "CARGO_HOME", "/cargo",
            "--setenv", "CARGO_TARGET_DIR", target_path, "--setenv", "CARGO_NET_OFFLINE", "true",
            "--setenv", "RUST_BACKTRACE", "0", "--setenv", "TMPDIR", "/tmp"]
    path = "/rust/bin:/usr/bin"
    if not compiler.is_relative_to("/usr"):
        tools = compiler.parents[1]
        args.extend(["--ro-bind", str(tools), "/compiler", "--dir", "/native-bin", "--symlink",
                     "/compiler/bin/" + compiler.name, "/native-bin/cc", "--symlink",
                     "/compiler/bin/x86_64-linux-gnu-ar", "/native-bin/ar", "--symlink",
                     "/compiler/bin/x86_64-linux-gnu-as", "/native-bin/as", "--symlink",
                     "/compiler/bin/x86_64-linux-gnu-ld.bfd", "/native-bin/ld",
                     "--setenv", "LD_LIBRARY_PATH", "/compiler/lib/x86_64-linux-gnu"])
        path = "/native-bin:" + path
    if Path("/etc/ssl/openssl.cnf").is_file():
        args.extend(["--ro-bind", "/etc/ssl/openssl.cnf", "/etc/ssl/openssl.cnf"])
    return [*args, "--setenv", "PATH", path]
