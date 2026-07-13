"""Guard against source-citation drift in the docs.

Runs ``scripts/check_doc_refs.py`` so ``uv run pytest`` fails if any doc cites a
source line past end-of-file, an unresolved file path, or a missing symbol
anchor. Keeps the ~900 ``file.py:NN`` / ``file.py::symbol`` references honest as
the code moves.
"""

import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def test_doc_references_resolve() -> None:
    result = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "check_doc_refs.py")],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"broken doc references:\n{result.stdout}"
