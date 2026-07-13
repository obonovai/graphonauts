"""``graphonauts summarize`` -- aggregate benchmark results into cross-DB tables.

Reads every persisted ``BenchmarkResult`` under ``results/benchmark/`` (taking
the latest timestamp per ``(db, client, query, mode)`` tuple), groups them by the
canonical query catalog, and renders one comparison table per query, then writes
a machine-readable ``summary.{json,csv}`` under ``results/summary/<mode>/<timestamp>/``
for the thesis's cross-DB tables and charts.

Pure reader: it never imports an adapter package or touches a database, so it
runs even when a given engine's Python driver is not installed. Everything is
derived from the on-disk JSON plus the shared ``QUERY_CATALOG`` -- the same
single source of truth the ``benchmark`` command persists against.

Persistence layout it consumes (written by ``commands/benchmark.py``)::

    results/benchmark/<db>/<client>/<query_id>/<mode>/<timestamp>/benchmark.json

Usage::

    uv run graphonauts summarize                       # server mode, every query
    uv run graphonauts summarize --mode client         # end-to-end wall-clock
    uv run graphonauts summarize --category traversal   # one category only
    uv run graphonauts summarize --query Q-G4 --db neo4j
    uv run graphonauts summarize --no-write             # console only, no files
"""

import csv
import json
from collections import defaultdict
from pathlib import Path

import typer

from graphonauts.base.queries import CATEGORIES, QUERY_CATALOG
from graphonauts.base.results import BenchmarkResult
from graphonauts.commands import DB_MODULES, RESULTS_PATH
from graphonauts.commands._common import timestamp
from graphonauts.utils import printer

_CATEGORY_BY_ID: dict[str, str] = {q.canonical_id: q.category for q in QUERY_CATALOG}
_NAME_BY_ID: dict[str, str] = {q.canonical_id: q.name for q in QUERY_CATALOG}
_CATALOG_ORDER: list[str] = [q.canonical_id for q in QUERY_CATALOG]
_VALID_MODES: tuple[str, ...] = ("server", "client")

# The columns the console tables and the CSV share. Times are milliseconds
# (``elapsed_s`` is seconds; ×1000 keeps sub-millisecond queries readable).
_TABLE_HEADERS = ["db", "client", "mean_ms", "median_ms", "p95_ms", "cold_ms", "peak_mb"]
_TABLE_ALIGN = ["<", "<", ">", ">", ">", ">", ">"]


def _fmt_mb(value: float | None) -> str:
    return f"{value:.2f}" if value is not None else "-"


def _peak_mb(result: BenchmarkResult) -> float | None:
    """Steady-state peak memory for the result's mode (warm window, cold fallback).

    ``server`` mode populates only ``server_memory_*``; ``client`` mode only
    ``client_memory_*`` (see ``base/results.RunMetric``), so we read the side
    that matches ``result.mode``.
    """
    metric = result.warm[0] if result.warm else result.cold
    if result.mode == "server":
        return metric.server_memory_peak_mb
    return metric.client_memory_peak_mb


def _latest_results(
    benchmark_root: Path,
    mode: str,
    db_filter: str | None,
    query_filter: str | None,
) -> dict[tuple[str, str, str], BenchmarkResult]:
    """Return the newest ``BenchmarkResult`` per ``(db, client, query_id)`` for a mode.

    Timestamp directory names are ``YYYY-MM-DD_HH-MM-SS`` and sort
    chronologically, so the lexicographically greatest one per tuple is the
    latest run. Optional ``db_filter`` / ``query_filter`` prune the glob early.
    """
    db_glob = db_filter if db_filter else "*"
    query_glob = query_filter if query_filter else "*"
    pattern = f"{db_glob}/*/{query_glob}/{mode}/*/benchmark.json"

    latest: dict[tuple[str, str, str], tuple[str, Path]] = {}
    for path in benchmark_root.glob(pattern):
        # .../benchmark/<db>/<client>/<query_id>/<mode>/<timestamp>/benchmark.json
        ts = path.parent.name
        query_id = path.parents[2].name
        client = path.parents[3].name
        db = path.parents[4].name
        key = (db, client, query_id)
        if key not in latest or ts > latest[key][0]:
            latest[key] = (ts, path)

    return {key: BenchmarkResult.load(path) for key, (_, path) in latest.items()}


def _write_summary(rows: list[dict[str, object]], mode: str) -> Path:
    """Persist the flattened rows as ``summary.json`` + ``summary.csv``."""
    out_dir = RESULTS_PATH / "summary" / mode / timestamp()
    out_dir.mkdir(parents=True, exist_ok=True)

    (out_dir / "summary.json").write_text(json.dumps(rows, indent=2))

    csv_path = out_dir / "summary.csv"
    fieldnames = [
        "db",
        "client",
        "query_id",
        "category",
        "mode",
        "cold_s",
        "mean_s",
        "median_s",
        "p95_s",
        "stdev_s",
        "min_s",
        "max_s",
        "peak_mb",
    ]
    with csv_path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    return out_dir


def _summarize(
    mode: str,
    category_filter: str | None,
    query_filter: str | None,
    db_filter: str | None,
    write: bool,
) -> None:
    if mode not in _VALID_MODES:
        raise typer.BadParameter(f"Unknown mode: {mode}. Available: {', '.join(_VALID_MODES)}")
    if category_filter is not None and category_filter not in CATEGORIES:
        raise typer.BadParameter(f"Unknown category: {category_filter}. Available: {', '.join(CATEGORIES)}")
    if query_filter is not None and query_filter not in _CATEGORY_BY_ID:
        raise typer.BadParameter(f"Unknown query id: {query_filter}. Available: {', '.join(_CATALOG_ORDER)}")
    if db_filter is not None and db_filter not in DB_MODULES:
        raise typer.BadParameter(f"Unknown database: {db_filter}. Available: {', '.join(DB_MODULES)}")

    benchmark_root = RESULTS_PATH / "benchmark"
    if not benchmark_root.is_dir():
        printer.warning(f"No benchmark results found under {benchmark_root}. Run `graphonauts benchmark ...` first.")
        return

    results = _latest_results(benchmark_root, mode, db_filter, query_filter)
    if not results:
        printer.warning(f"No {mode}-mode results match the given filters under {benchmark_root}.")
        return

    printer.header(f"Benchmark summary -- {mode} mode ({len(results)} result{'s' if len(results) != 1 else ''})")

    # Group by canonical query id, then walk categories in catalog order.
    by_query: dict[str, list[tuple[str, str, BenchmarkResult]]] = defaultdict(list)
    for (db, client, query_id), result in results.items():
        by_query[query_id].append((db, client, result))

    csv_rows: list[dict[str, object]] = []
    present_ids: set[str] = set(by_query)

    for category in CATEGORIES:
        if category_filter is not None and category != category_filter:
            continue
        category_ids = [
            qid for qid in _CATALOG_ORDER if _CATEGORY_BY_ID.get(qid) == category and qid in by_query
        ]
        if not category_ids:
            continue

        printer.subheader(f"Category: {category}")
        for query_id in category_ids:
            entries = sorted(by_query[query_id], key=lambda e: (e[0], e[1]))
            printer.info(f"[bold]{query_id}[/bold] -- {_NAME_BY_ID.get(query_id, '')}")
            table_rows: list[list[str]] = []
            for db, client, result in entries:
                summary = result.summary
                peak = _peak_mb(result)
                table_rows.append(
                    [
                        db,
                        client,
                        f"{summary['mean'] * 1000:.3f}",
                        f"{summary['median'] * 1000:.3f}",
                        f"{summary['p95'] * 1000:.3f}",
                        f"{result.cold.elapsed_s * 1000:.3f}",
                        _fmt_mb(peak),
                    ]
                )
                csv_rows.append(
                    {
                        "db": db,
                        "client": client,
                        "query_id": query_id,
                        "category": category,
                        "mode": mode,
                        "cold_s": result.cold.elapsed_s,
                        "mean_s": summary["mean"],
                        "median_s": summary["median"],
                        "p95_s": summary["p95"],
                        "stdev_s": summary["stdev"],
                        "min_s": summary["min"],
                        "max_s": summary["max"],
                        "peak_mb": peak,
                    }
                )
            printer.table(headers=_TABLE_HEADERS, rows=table_rows, alignments=_TABLE_ALIGN)
            printer.blank()

    # Coverage note: which catalog queries (in the current scope) have no data yet.
    scoped_ids = [
        qid
        for qid in _CATALOG_ORDER
        if (category_filter is None or _CATEGORY_BY_ID.get(qid) == category_filter)
        and (query_filter is None or qid == query_filter)
    ]
    missing = [qid for qid in scoped_ids if qid not in present_ids]
    if missing:
        printer.warning(f"No {mode}-mode results yet for: {', '.join(missing)}")

    if write:
        out_dir = _write_summary(csv_rows, mode)
        printer.key_value("saved", str(out_dir))


def summarize(
    mode: str = typer.Option("server", "--mode", help="Measurement mode to summarize: server or client."),
    category: str | None = typer.Option(
        None, "--category", help=f"Filter to one category: {', '.join(CATEGORIES)}."
    ),
    query: str | None = typer.Option(None, "--query", help="Filter to one canonical query id (e.g. Q-G4)."),
    db: str | None = typer.Option(None, "--db", help="Filter to one database."),
    write: bool = typer.Option(True, "--write/--no-write", help="Write summary.json + summary.csv (default on)."),
) -> None:
    """Aggregate persisted BenchmarkResults into cross-DB comparison tables."""
    _summarize(mode, category, query, db, write)
