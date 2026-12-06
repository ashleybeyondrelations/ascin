"""Compatibility entry for the owned release_docker_check utility."""
import importlib
from pathlib import Path
import runpy
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "utilities"))
if __name__ == "__main__":
    runpy.run_module("ascin_rehearsal.release_docker_check", run_name="__main__")
else:
    sys.modules[__name__] = importlib.import_module("ascin_rehearsal.release_docker_check")
