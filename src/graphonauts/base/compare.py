"""Cross-database result-equivalence checking.

The benchmark runner measures *how fast* a query answers; it never checks that
two engines answer with the *same data*. This module supplies that missing
correctness axis, consumed by the ``capture`` and ``compare`` commands.

Two responsibilities are kept deliberately separate because they answer
different questions:

* ``to_jsonable`` turns a driver's native cell value into a JSON-serialisable,
  human-readable form so the ``capture`` command can persist a result set that
  a human can still eyeball. It preserves shape -- a timestamp becomes a
  readable ISO string, an integer stays an integer.
* ``normalize_rows`` / ``compare_results`` answer the equivalence question and
  therefore do the opposite: they *erase* representational differences. The one
  that matters in practice is temporal. Postgres returns ``datetime`` objects
  (which ``capture`` serialises to ISO strings), while every Neo4j query coerces
  dates to integer epoch-milliseconds via ``.epochMillis`` before they leave
  the server. Left alone, ``"2010-06-01T00:00:00+00:00"`` and ``1275350400000``
  would read as a mismatch even though they denote the same instant. The
  canonical form is integer epoch-milliseconds: ISO strings and ``datetime`` /
  ``date`` objects are folded onto it, while genuine integers (ids, counts, and
  Neo4j's already-converted timestamps) pass straight through. There is no
  ambiguity to resolve -- nothing that is a plain integer on one side arrives as
  a timestamp on the other.

Equivalence is judged as a multiset (order-insensitive) so that queries without
a defined ``ORDER BY`` -- where row order is engine discretion -- do not report
false mismatches. Row order is still computed and surfaced as ``order_match``
for the queries where it is meaningful.
"""

import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from json import dumps
from typing import Any

# Matches an ISO-8601 date or date-time: ``1980-02-14`` or
# ``2010-06-01T00:00:00[.ffffff][+00:00|Z]`` (space or ``T`` separator). Kept
# strict so free-text content columns are never mistaken for a timestamp.
_ISO_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}"
    r"(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?$"
)


def to_jsonable(value: Any) -> Any:
    """Convert a driver cell value into a JSON-serialisable, readable form.

    Handles the types the async drivers hand back that ``json.dumps`` refuses:
    ``datetime`` / ``date`` (and Neo4j's temporal objects, which expose an
    ``iso_format`` / ``to_native`` duck type), ``Decimal``, and ``bytes``.
    Containers recurse. Everything JSON already understands is returned as is.
    """
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return _number(value)
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    # Neo4j temporal types (neo4j.time.DateTime / Date / Time): convert to a
    # native Python temporal, then recurse, without importing neo4j here.
    native = getattr(value, "to_native", None)
    if callable(native):
        return to_jsonable(native())
    iso = getattr(value, "iso_format", None)
    if callable(iso):
        return iso()
    return str(value)


def _number(value: Decimal | float) -> int | float:
    """Collapse an integral Decimal/float to ``int``; otherwise ``float``."""
    f = float(value)
    return int(f) if f.is_integer() else f


def _dt_to_millis(dt: datetime) -> int:
    """Epoch-milliseconds for a ``datetime``; naive values are assumed UTC."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return round(dt.timestamp() * 1000)


def canonical_cell(value: Any) -> Any:
    """Fold one cell onto its canonical, comparable form.

    Temporals (``datetime`` / ``date`` objects, Neo4j temporal objects, and ISO
    strings) become integer epoch-milliseconds; integral numbers become ``int``;
    everything else is returned unchanged. Accepts both raw driver values and
    the already-``to_jsonable``-serialised values read back from a capture file,
    so it is correct whether called at compare time or directly in tests.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, datetime):
        return _dt_to_millis(value)
    if isinstance(value, date):
        return _dt_to_millis(datetime(value.year, value.month, value.day, tzinfo=UTC))
    if isinstance(value, Decimal):
        return _number(value)
    if isinstance(value, float):
        return _number(value)
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        if _ISO_RE.match(value):
            try:
                return _dt_to_millis(datetime.fromisoformat(value.replace("Z", "+00:00")))
            except ValueError:
                return value
        return value
    if isinstance(value, (list, tuple)):
        return [canonical_cell(v) for v in value]
    if isinstance(value, dict):
        return {str(k): canonical_cell(v) for k, v in value.items()}
    native = getattr(value, "to_native", None)
    if callable(native):
        return canonical_cell(native())
    return value


def normalize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Apply ``canonical_cell`` to every cell of every row."""
    return [{k: canonical_cell(v) for k, v in row.items()} for row in rows]


def _row_key(row: dict[str, Any]) -> str:
    """Stable, hashable key for a normalised row (handles list-valued cells)."""
    return dumps(row, sort_keys=True, default=str)


@dataclass
class ComparisonResult:
    """Verdict of comparing two result sets by canonical id.

    ``data_match`` is the pass/fail signal and is order-insensitive (multiset
    equality). ``order_match`` is reported alongside it and is the meaningful
    signal only for queries with a defined ``ORDER BY``.
    """

    columns_a: list[str]
    columns_b: list[str]
    columns_match: bool
    row_count_a: int
    row_count_b: int
    row_count_match: bool
    data_match: bool
    order_match: bool
    ordered: bool
    sample_only_in_a: list[dict[str, Any]] = field(default_factory=list)
    sample_only_in_b: list[dict[str, Any]] = field(default_factory=list)


def compare_results(
    rows_a: list[dict[str, Any]],
    rows_b: list[dict[str, Any]],
    *,
    ordered: bool,
    sample_limit: int = 5,
) -> ComparisonResult:
    """Compare two result sets after normalisation.

    Args:
        rows_a / rows_b: result sets, either raw driver rows or rows read back
            from capture files.
        ordered: whether the source query defines a deterministic order. Does
            not change ``data_match`` (always multiset); documents intent and
            makes ``order_match`` interpretable by the caller.
        sample_limit: how many example rows-only-on-one-side to surface.
    """
    na = normalize_rows(rows_a)
    nb = normalize_rows(rows_b)

    cols_a = sorted({k for row in na for k in row})
    cols_b = sorted({k for row in nb for k in row})

    keys_a = [_row_key(r) for r in na]
    keys_b = [_row_key(r) for r in nb]
    count_a = Counter(keys_a)
    count_b = Counter(keys_b)

    by_key: dict[str, dict[str, Any]] = {}
    for key, row in zip(keys_a, na, strict=True):
        by_key.setdefault(key, row)
    for key, row in zip(keys_b, nb, strict=True):
        by_key.setdefault(key, row)

    only_a = list((count_a - count_b).elements())[:sample_limit]
    only_b = list((count_b - count_a).elements())[:sample_limit]

    return ComparisonResult(
        columns_a=cols_a,
        columns_b=cols_b,
        columns_match=cols_a == cols_b,
        row_count_a=len(rows_a),
        row_count_b=len(rows_b),
        row_count_match=len(rows_a) == len(rows_b),
        data_match=count_a == count_b,
        order_match=keys_a == keys_b,
        ordered=ordered,
        sample_only_in_a=[by_key[k] for k in only_a],
        sample_only_in_b=[by_key[k] for k in only_b],
    )
