"""``graphonauts compare <db_a> <db_b>`` -- cross-DB result-equivalence check.

Reads the most recent ``capture`` output for each database and asks whether the
two engines returned the same data for each query. Runs entirely offline against
the saved ``results/capture/`` files -- no live container -- so the two engines can be
captured one at a time (bring one up, capture, tear down, repeat) and compared
afterwards.

Equivalence is judged by ``base.compare.compare_results``: column set, row
count, and an order-insensitive multiset of normalised rows (the pass/fail
signal). Row order is reported alongside as ``order`` and is only meaningful for
queries whose native form defines an ``ORDER BY``. A per-query verdict table is
printed and the full structured diff is written to
``results/compare/<db_a>-vs-<db_b>/<timestamp>/compare.json``.
"""

import json
from dataclasses import asdict
from typing import Any

import typer

from graphonauts.base.compare import compare_results
from graphonauts.base.queries import get_all_canonical_ids
from graphonauts.commands import DB_MODULES, RESULTS_PATH
from graphonauts.commands._common import get_queries, load_adapter, timestamp
from graphonauts.utils import printer


def _latest_capture(db_name: str, client_slug: str, query_id: str) -> dict[str, Any] | None:
    """Newest ``result.json`` for a (db, client, query), or None if never captured."""
    base = RESULTS_PATH / "capture" / db_name / client_slug / query_id
    if not base.is_dir():
        return None
    ts_dirs = [d for d in base.iterdir() if d.is_dir() and (d / "result.json").is_file()]
    if not ts_dirs:
        return None
    # Timestamp dir names are ``YYYY-MM-DD_HH-MM-SS`` -> lexical == chronological.
    latest = max(ts_dirs, key=lambda d: d.name)
    return json.loads((latest / "result.json").read_text())  # type: ignore[no-any-return]


def _is_ordered(db_name: str, client_slug: str, query_id: str) -> bool:
    """True if the native query defines an ORDER BY (so row order is meaningful)."""
    native = get_queries(db_name, client_slug).get(query_id)
    if native is None or not isinstance(native.query, str):
        return False
    return "ORDER BY" in native.query.upper()


def compare(
    db_a: str = typer.Argument(..., help=f"First database. One of: {', '.join(DB_MODULES)}"),
    db_b: str = typer.Argument(..., help=f"Second database. One of: {', '.join(DB_MODULES)}"),
    query: str | None = typer.Option(
        None, "--query", help="Single canonical id; omit to compare all captured queries."
    ),
    client_a: str | None = typer.Option(
        None, "--client-a", help="Client slug for db_a; defaults to its DEFAULT_CLIENT."
    ),
    client_b: str | None = typer.Option(
        None, "--client-b", help="Client slug for db_b; defaults to its DEFAULT_CLIENT."
    ),
) -> None:
    """Compare captured result rows between two databases, query by query."""
    slug_a = client_a or load_adapter(db_a).DEFAULT_CLIENT
    slug_b = client_b or load_adapter(db_b).DEFAULT_CLIENT

    if query is not None:
        query_ids = [query]
    else:
        query_ids = [
            qid
            for qid in get_all_canonical_ids()
            if _latest_capture(db_a, slug_a, qid) is not None and _latest_capture(db_b, slug_b, qid) is not None
        ]

    printer.header(f"Comparing {db_a} ({slug_a}) vs {db_b} ({slug_b})")
    printer.blank()

    table_rows: list[list[str]] = []
    records: list[dict[str, Any]] = []
    n_pass = 0

    for qid in query_ids:
        cap_a = _latest_capture(db_a, slug_a, qid)
        cap_b = _latest_capture(db_b, slug_b, qid)
        if cap_a is None or cap_b is None:
            missing = db_a if cap_a is None else db_b
            table_rows.append([qid, "-", "-", "-", "-", f"MISSING ({missing})"])
            records.append({"query_id": qid, "verdict": "missing", "missing_on": missing})
            continue

        ordered = _is_ordered(db_a, slug_a, qid)
        cmp = compare_results(cap_a["rows"], cap_b["rows"], ordered=ordered)
        verdict_ok = cmp.columns_match and cmp.row_count_match and cmp.data_match
        if verdict_ok:
            n_pass += 1
        order_cell = "-" if not ordered else ("yes" if cmp.order_match else "NO")
        table_rows.append(
            [
                qid,
                f"{cmp.row_count_a:,}",
                f"{cmp.row_count_b:,}",
                "yes" if cmp.columns_match else "NO",
                "yes" if cmp.data_match else "NO",
                "PASS" if verdict_ok else "FAIL",
            ]
        )
        record = {"query_id": qid, "verdict": "pass" if verdict_ok else "fail", "order": order_cell, **asdict(cmp)}
        records.append(record)

    printer.table(
        headers=["Query", f"{db_a} rows", f"{db_b} rows", "Cols", "Data", "Verdict"],
        rows=table_rows,
        alignments=["<", ">", ">", "<", "<", "<"],
    )
    printer.blank()

    # Surface a couple of sample mismatches for the failing queries.
    for rec in records:
        if rec.get("verdict") == "fail":
            printer.warning(f"{rec['query_id']}: data mismatch")
            for side in ("sample_only_in_a", "sample_only_in_b"):
                for sample in rec.get(side, [])[:2]:
                    printer.key_value(f"  {side.replace('sample_only_in_', 'only in ')}", json.dumps(sample))

    out_dir = RESULTS_PATH / "compare" / f"{db_a}-vs-{db_b}" / timestamp()
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "compare.json"
    out_path.write_text(
        json.dumps(
            {"db_a": db_a, "client_a": slug_a, "db_b": db_b, "client_b": slug_b, "results": records},
            indent=2,
        )
    )

    compared = sum(1 for r in records if r.get("verdict") in {"pass", "fail"})
    if compared and n_pass == compared:
        printer.info(f"Result equivalence: {n_pass}/{compared} queries match. ALL OK")
    else:
        printer.error(f"Result equivalence: {n_pass}/{compared} queries match.")
    printer.key_value("saved", str(out_path))
