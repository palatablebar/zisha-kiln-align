"""Pytest bootstrap: make the ``src`` layout importable without ``PYTHONPATH``.

The supported invocation remains ``PYTHONPATH=src python3 -m pytest -q``
(see RUNNING.md); this shim additionally lets a plain ``pytest`` run from the
repository root collect the suite.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parent / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
