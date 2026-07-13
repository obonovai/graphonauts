#!/usr/bin/env python3
"""Validate source-code citations in the docs against the actual source tree.

The docs cite source locations two ways:

* ``path/to/file.py:LINE`` (or ``:LINE-LINE``) -- a line-number citation. Cheap
  to write but rots when code moves; this script fails on any citation whose
  line runs past the target file's end.
* ``path/to/file.py::symbol`` -- a symbol-anchor citation. Rot-proof: it fails
  only if the named ``def`` / ``class`` / module-level assignment disappears.
  Prefer this form for high-traffic references.

A citation whose file cannot be resolved (a path with a directory component that
matches nothing) is also a failure. Bare ambiguous basenames that match several
files are skipped with a note rather than failed, since they cannot be
disambiguated. Run this in pre-commit / CI:

    uv run python scripts/check_doc_refs.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SRC = REPO / "src"
DOC_FILES = sorted((REPO / "docs").rglob("*.md")) + [REPO / "README.md"]

# ``foo/bar.py:12`` or ``foo/bar.py:12-20`` (not preceded by a word/path char).
LINE_REF = re.compile(r"(?<![\w./])((?:\.\./)?[\w./-]*?[\w-]+\.py):(\d+)(?:-(\d+))?")
# ``foo/bar.py::SYMBOL``.
SYMBOL_REF = re.compile(r"(?<![\w./])((?:\.\./)?[\w./-]*?[\w-]+\.py)::(\w+)")


def resolve(path_str: str) -> tuple[Path | None, str]:
    """Resolve a cited path to a source file. Returns (path, status)."""
    rel = path_str.lstrip("./")
    for candidate in (REPO / path_str, REPO / rel, SRC / "graphonauts" / rel):
        if candidate.is_file():
            return candidate, "ok"
    tail = [m for m in SRC.rglob(Path(rel).name) if str(m).replace("\\", "/").endswith(rel)]
    if len(tail) == 1:
        return tail[0], "ok"
    if len(tail) > 1:
        return None, "ambiguous"
    has_dir = "/" in rel
    matches = list(SRC.rglob(Path(rel).name))
    if not has_dir and len(matches) > 1:
        return None, "ambiguous"
    return None, "missing"


def symbol_defined(path: Path, symbol: str) -> bool:
    pattern = re.compile(rf"^\s*(?:async\s+def|def|class)\s+{re.escape(symbol)}\b|^\s*{re.escape(symbol)}\s*[:=]")
    return any(pattern.search(line) for line in path.read_text().splitlines())


def main() -> int:
    errors: list[str] = []
    skipped = 0

    for doc in DOC_FILES:
        if not doc.is_file():
            continue
        for lineno, text in enumerate(doc.read_text().splitlines(), start=1):
            for m in LINE_REF.finditer(text):
                path_str, start, end = m.group(1), int(m.group(2)), m.group(3)
                target, status = resolve(path_str)
                if status == "ambiguous":
                    skipped += 1
                    continue
                if target is None:
                    errors.append(f"{doc.relative_to(REPO)}:{lineno}: unresolved file '{path_str}'")
                    continue
                n_lines = len(target.read_text().splitlines())
                hi = int(end) if end else start
                if hi > n_lines:
                    errors.append(
                        f"{doc.relative_to(REPO)}:{lineno}: '{path_str}:{m.group(2)}"
                        f"{'-' + end if end else ''}' past EOF ({target.relative_to(REPO)} has {n_lines} lines)"
                    )
            for m in SYMBOL_REF.finditer(text):
                path_str, symbol = m.group(1), m.group(2)
                target, status = resolve(path_str)
                if status == "ambiguous":
                    skipped += 1
                    continue
                if target is None:
                    errors.append(f"{doc.relative_to(REPO)}:{lineno}: unresolved file '{path_str}'")
                elif not symbol_defined(target, symbol):
                    errors.append(
                        f"{doc.relative_to(REPO)}:{lineno}: symbol '{symbol}' not defined in {target.relative_to(REPO)}"
                    )

    for e in errors:
        print(e)
    note = f" ({skipped} ambiguous bare-basename refs skipped)" if skipped else ""
    print(f"\n{'FAIL' if errors else 'OK'}: {len(errors)} broken doc reference(s){note}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
