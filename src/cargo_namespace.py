"""Offline native toolchain namespace. All writable paths belong to one invocation."""
from functools import cache
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


@cache
def proc_free_rust_tools():
    # Keep these host files private for the lifetime of this controller. Only
    # their read-only bind mounts enter the worker. Cargo resets the library
    # path when launching rustc/rustdoc, so each launcher sets it at exec.
    folder = tempfile.TemporaryDirectory(prefix="ascin-rust-tools-")
    for tool in ("rustc", "rustdoc"):
        launcher = Path(folder.name) / tool
        launcher.write_text("#!/bin/sh\n"
                            'export LD_LIBRARY_PATH="/rust/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"\n'
                            f'exec /rust/bin/{tool} "$@" --sysroot /rust -C linker-features=-lld\n')
        launcher.chmod(0o500)
    return folder


def cargo_namespace(source, target, *, source_path="/source", target_path="/target",
                    writable_source=True, writable_target=True):
    toolchain = Path(subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()).resolve()
    registry = Path(os.environ["CARGO_HOME"]).resolve() / "registry"
    compiler = Path(shutil.which("cc") or "/usr/bin/cc").resolve()
    proc_free = os.environ.get("ASCIN_CARGO_PROCLESS") == "1"
    proc_mount = [] if proc_free else ["--proc", "/proc"]
    args = ["/usr/bin/bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
            "--ro-bind", "/usr", "/usr", "--symlink", "usr/bin", "/bin", "--symlink", "usr/lib", "/lib",
            "--symlink", "usr/lib64", "/lib64", "--dev", "/dev", *proc_mount, "--tmpfs", "/tmp",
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
    if proc_free:
        if compiler.is_relative_to("/usr"):
            # /etc/alternatives is outside the sandbox; use the resolved linker.
            args.extend(["--dir", "/native-bin", "--symlink", str(compiler), "/native-bin/cc"])
            path = "/native-bin:" + path
        folder = Path(proc_free_rust_tools().name)
        for tool in ("rustc", "rustdoc"):
            launcher = "/native-bin/" + tool
            args.extend(["--ro-bind", str(folder / tool), launcher, "--setenv", tool.upper(), launcher])
        library_path = "/rust/lib"
        if not compiler.is_relative_to("/usr"):
            library_path += ":/compiler/lib/x86_64-linux-gnu"
        args.extend(["--setenv", "LD_LIBRARY_PATH", library_path])
    if Path("/etc/ssl/openssl.cnf").is_file():
        args.extend(["--ro-bind", "/etc/ssl/openssl.cnf", "/etc/ssl/openssl.cnf"])
    return [*args, "--setenv", "PATH", path]
