"""Resolve utility ownership in a source checkout or a signed Flow component."""
import importlib
from pathlib import Path
import sys


def root():
    here = Path(__file__).resolve().parent
    root = here if (here / "ascin_rehearsal").is_dir() else here.parent / "utilities"
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    return root


def expose(name, caller):
    root()
    module = importlib.import_module("ascin_rehearsal." + name)
    if caller == "__main__":
        sys.exit(module.main() if hasattr(module, "main") else None)
    sys.modules[caller] = module
