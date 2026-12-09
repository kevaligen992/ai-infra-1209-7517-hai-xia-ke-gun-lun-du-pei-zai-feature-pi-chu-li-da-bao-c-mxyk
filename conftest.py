"""Pytest bootstrap: make the src/ layout importable without an editable install.

The project is a pure-stdlib ``src``-layout package and RUNNING.md documents
``PYTHONPATH=src python3 -m pytest``. This conftest additionally lets a plain
``pytest`` invocation from the repository root (or the tests directory) resolve
``ferry_berth_feats`` regardless of the caller's PYTHONPATH.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parent / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
