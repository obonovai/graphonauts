"""``graphonauts benchmark <db>`` -- per-(db, client, query, mode) measurement.

Runs one benchmark invocation: cold-prep, one cold measurement, then
``runs`` warm measurements, persisted as a single ``BenchmarkResult``
JSON. The two-mode methodology (``--mode server`` for engine-only
time, ``--mode client`` for end-to-end wall-clock) lives in the
``runner.dispatch.run_benchmark`` entry point this command thinly
wraps.

The CLI validates the (db, client, query, mode, runs) tuple before
the runner starts so a typo on ``--query`` or ``--client`` surfaces
as a clear error rather than a mid-run exception. Discovery uses the
adapter's ``CLIENTS`` registry: passing ``--client`` looks up the
slug, omitting it falls back to that adapter's ``DEFAULT_CLIENT``.

Persistence: ``results/benchmark/<db>/<client>/<query_id>/<mode>/<timestamp>/benchmark.json``.
The same timestamp module ``commands/_common.timestamp`` provides
the directory name shared with load and verify, so every record from
a session sorts together in chronological order.
"""

import asyncio

import typer

from graphonauts.base.queries import QUERY_CATALOG
from graphonauts.commands import DB_MODULES, RESULTS_PATH
from graphonauts.commands._common import get_queries, load_adapter, timestamp
from graphonauts.runner.dispatch import run_benchmark
from graphonauts.utils import printer

_VALID_QUERY_IDS: set[str] = {q.canonical_id for q in QUERY_CATALOG}
_VALID_MODES: tuple[str, ...] = ("server", "client")


async def _benchmark(db_name: str, client_name: str | None, query_id: str, mode: str, runs: int) -> None:
    if db_name not in DB_MODULES:
        raise typer.BadParameter(f"Unknown database: {db_name}. Available: {', '.join(DB_MODULES)}")
    if query_id not in _VALID_QUERY_IDS:
        raise typer.BadParameter(f"Unknown query id: {query_id}. Available: {', '.join(sorted(_VALID_QUERY_IDS))}")
    if mode not in _VALID_MODES:
        raise typer.BadParameter(f"Unknown mode: {mode}. Available: {', '.join(_VALID_MODES)}")
    if runs < 1:
        raise typer.BadParameter(f"--runs must be >= 1, got {runs}")

    # Validate client name eagerly so a typo doesn't take the container
    # restart hit before failing. The runner re-validates internally; this
    # check is purely a fast-fail UX.
    adapter = load_adapter(db_name)
    resolved_slug: str = client_name or adapter.DEFAULT_CLIENT
    if resolved_slug not in adapter.CLIENTS:
        raise typer.BadParameter(
            f"Unknown client '{resolved_slug}' for {db_name}. Available: {', '.join(sorted(adapter.CLIENTS))}"
        )

    # Reject queries the adapter does not implement before the runner
    # tries to look them up. Two reasons an entry might be missing:
    # (1) the engine fundamentally cannot answer the query (e.g.
    # NebulaGraph forbids non-indexed property scans, so Q-S2 has no
    # nGQL translation), (2) the per-adapter native syntax just has
    # not been written yet in an earlier query phase. The error
    # message names both so the user can tell the two apart.
    available_queries = get_queries(db_name, resolved_slug)
    if query_id not in available_queries:
        raise typer.BadParameter(
            f"Query '{query_id}' is not supported on {db_name}/{resolved_slug}. "
            f"Either the engine cannot answer it (see docs/queries.md) "
            f"or the per-adapter translation has not been written yet. "
            f"Available queries on this adapter: {', '.join(sorted(available_queries))}."
        )

    printer.header(f"Benchmark {db_name}/{resolved_slug} -- {query_id} ({mode}, {runs} warm runs)")
    printer.blank()

    result_path = RESULTS_PATH / "benchmark" / db_name / resolved_slug / query_id / mode / timestamp()
    result = await run_benchmark(
        db_name=db_name,
        client_name=resolved_slug,
        query_id=query_id,
        mode=mode,  # type: ignore[arg-type]
        runs=runs,
        output_dir=result_path,
    )

    printer.table(
        headers=["metric", "elapsed_s"],
        rows=[
            ["cold", f"{result.cold.elapsed_s:.6f}"],
            ["warm mean", f"{result.summary['mean']:.6f}"],
            ["warm median", f"{result.summary['median']:.6f}"],
            ["warm p95", f"{result.summary['p95']:.6f}"],
            ["warm stdev", f"{result.summary['stdev']:.6f}"],
            ["warm min", f"{result.summary['min']:.6f}"],
            ["warm max", f"{result.summary['max']:.6f}"],
        ],
        alignments=["<", ">"],
    )
    printer.blank()

    # Memory table -- one side per mode. Server mode populates only
    # server_memory_*; client mode populates only client_memory_*. The
    # header line at the top already names which mode, so the table's
    # column labels stay neutral (peak_mb, baseline_mb, usage_mb).
    if mode == "server":
        cold_metric_mem = (
            result.cold.server_memory_peak_mb,
            result.cold.server_memory_baseline_mb,
            result.cold.server_memory_usage_mb,
        )
        warm_metric_mem = (
            result.warm[0].server_memory_peak_mb if result.warm else None,
            result.warm[0].server_memory_baseline_mb if result.warm else None,
            result.warm[0].server_memory_usage_mb if result.warm else None,
        )
    else:
        cold_metric_mem = (
            result.cold.client_memory_peak_mb,
            result.cold.client_memory_baseline_mb,
            result.cold.client_memory_usage_mb,
        )
        warm_metric_mem = (
            result.warm[0].client_memory_peak_mb if result.warm else None,
            result.warm[0].client_memory_baseline_mb if result.warm else None,
            result.warm[0].client_memory_usage_mb if result.warm else None,
        )

    def _fmt_mb(v: float | None) -> str:
        return f"{v:.2f}" if v is not None else "-"

    printer.table(
        headers=["phase", "peak_mb", "baseline_mb", "usage_mb"],
        rows=[
            ["cold", _fmt_mb(cold_metric_mem[0]), _fmt_mb(cold_metric_mem[1]), _fmt_mb(cold_metric_mem[2])],
            ["warm", _fmt_mb(warm_metric_mem[0]), _fmt_mb(warm_metric_mem[1]), _fmt_mb(warm_metric_mem[2])],
        ],
        alignments=["<", ">", ">", ">"],
    )
    printer.blank()
    printer.key_value("saved", str(result_path))


def benchmark(
    db: str = typer.Argument(..., help=f"Database to benchmark. One of: {', '.join(DB_MODULES)}"),
    client: str | None = typer.Option(None, "--client", help="Client slug. Defaults to the adapter's DEFAULT_CLIENT."),
    query: str = typer.Option(..., "--query", help="Canonical query id, e.g. Q-S1."),
    mode: str = typer.Option("server", "--mode", help="Measurement mode: server or client."),
    runs: int = typer.Option(50, "--runs", help="Number of warm iterations after the cold run."),
) -> None:
    """Run one benchmark invocation and persist a BenchmarkResult JSON."""
    asyncio.run(_benchmark(db, client, query, mode, runs))
