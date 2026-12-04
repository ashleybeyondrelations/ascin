"""Build a managed candidate with an offline Rust toolchain and a disposable Linux namespace."""
import os
from pathlib import Path
import subprocess
import sys

if "cargo_namespace" not in globals():
    from cargo_namespace import cargo_namespace

target = Path(os.environ["CARGO_TARGET_DIR"]).resolve()
target.mkdir(parents=True, exist_ok=True)
subprocess.run([*cargo_namespace(Path.cwd(), target), "--", "/rust/bin/cargo", *sys.argv[1:]],
               check=True, timeout=1200)
