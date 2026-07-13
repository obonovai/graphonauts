"""Shared cold/warm measurement engine behind the four benchmark runners.

The benchmark matrix is two independent axes -- ``--mode`` (server vs client)
and ``api_style`` (async vs sync) -- but every combination runs the same
skeleton:

1. Cold-prep (restart, cache drop, reconnect).
2. Cold window: open a fresh memory monitor, take one measurement, snapshot the
   monitor's baseline / peak / usage onto the cold ``RunMetric``.
3. Warm window: open a second monitor, take ``runs`` measurements; every warm
   ``RunMetric`` carries the same warm-window memory triple because per-run
   sampling would dominate sub-millisecond query timing.
4. Persist the assembled ``BenchmarkResult`` and plot the cold window.

The two axes reduce to small strategy values rather than duplicated bodies:

- ``make_monitor`` -- a zero-arg factory returning a fresh memory monitor (the
  server-memory factory in server mode, ``ClientMemoryMonitor`` in client mode);
  a fresh instance per phase so warm's ``.start()`` cannot overwrite cold's
  snapshot.
- ``measure_once`` -- runs one measurement and returns its ``elapsed_s`` (the
  server timer in server mode, a ``TimeMonitor`` around the client call in
  client mode). The async engine awaits it; the sync engine calls it.
- ``side`` -- ``"server"`` or ``"client"``, selecting which ``*_memory_*`` fields
  a monitor snapshot writes; the other side stays ``None``.
- ``plot`` -- renders the cold window (``memory.png`` [+ ``memory_per_container``]
  in server mode, ``client_memory.png`` in client mode).

The ``try / finally`` around each body guarantees ``aclose()`` / ``close()`` runs
even if a timer call or the save step raises, so ``aiohttp``-backed drivers
(``python-arango-async``, the OrientDB REST adapter) do not leak their
``ClientSession`` / ``TCPConnector``.
"""

import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Literal

from graphonauts.base.queries import Query
from graphonauts.base.results import BenchmarkResult, RunMetric
from graphonauts.runner.cold import prepare_cold_async, prepare_cold_sync
from graphonauts.runner.stats import compute_summary
from graphonauts.utils import MultiServerMemoryMonitor

Side = Literal["server", "client"]
PlotFn = Callable[[Any, Path], None]


def _cold_metric(elapsed_s: float, monitor: Any, side: Side) -> RunMetric:
    """Build the cold ``RunMetric`` (run_index 0) with the monitor's snapshot."""
    peak = float(monitor.peak_mb)
    baseline = float(monitor.baseline_mb)
    usage = float(monitor.memory_usage_mb)
    if side == "server":
        return RunMetric(
            run_index=0,
            elapsed_s=elapsed_s,
            server_memory_peak_mb=peak,
            server_memory_baseline_mb=baseline,
            server_memory_usage_mb=usage,
        )
    return RunMetric(
        run_index=0,
        elapsed_s=elapsed_s,
        client_memory_peak_mb=peak,
        client_memory_baseline_mb=baseline,
        client_memory_usage_mb=usage,
    )


def _apply_warm_memory(metrics: list[RunMetric], monitor: Any, side: Side) -> None:
    """Copy the warm-window monitor snapshot onto every warm ``RunMetric``."""
    peak = float(monitor.peak_mb)
    baseline = float(monitor.baseline_mb)
    usage = float(monitor.memory_usage_mb)
    for m in metrics:
        if side == "server":
            m.server_memory_peak_mb = peak
            m.server_memory_baseline_mb = baseline
            m.server_memory_usage_mb = usage
        else:
            m.client_memory_peak_mb = peak
            m.client_memory_baseline_mb = baseline
            m.client_memory_usage_mb = usage


def _assemble_result(
    *,
    db_name: str,
    client_name: str,
    api_style: Literal["sync", "async"],
    query: Query,
    mode: Side,
    cold_metric: RunMetric,
    warm_metrics: list[RunMetric],
    output_dir: Path,
) -> BenchmarkResult:
    """Summarise the warm window, build the ``BenchmarkResult``, and persist it."""
    result = BenchmarkResult(
        database=db_name,
        client_name=client_name,
        query_id=query.canonical_id,
        mode=mode,
        api_style=api_style,
        params=dict(query.params),
        cold=cold_metric,
        warm=warm_metrics,
        summary=compute_summary([m.elapsed_s for m in warm_metrics]),
        timestamp=time.time(),
    )
    result.save(output_dir)
    return result


def plot_server(monitor: Any, output_dir: Path) -> None:
    """Render the cold server-memory window (per-container plot for multi-node DBs)."""
    monitor.plot(save_path=str(output_dir / "memory.png"), show=False)
    if isinstance(monitor, MultiServerMemoryMonitor):
        monitor.plot_per_container(save_path=str(output_dir / "memory_per_container.png"), show=False)


def plot_client(monitor: Any, output_dir: Path) -> None:
    """Render the cold client-memory window."""
    monitor.plot(save_path=str(output_dir / "client_memory.png"), show=False)


async def run_async(
    *,
    db_name: str,
    client_name: str,
    api_style: Literal["sync", "async"],
    client: Any,
    query: Query,
    container_manager: Any,
    make_monitor: Callable[[], Any],
    measure_once: Callable[[], Awaitable[float]],
    side: Side,
    plot: PlotFn,
    runs: int,
    output_dir: Path,
) -> BenchmarkResult:
    """Run one benchmark against an async client and return the assembled result."""
    try:
        await prepare_cold_async(client, container_manager)

        cold_monitor = make_monitor()
        with cold_monitor:
            cold_elapsed = await measure_once()
        cold_metric = _cold_metric(cold_elapsed, cold_monitor, side)

        warm_monitor = make_monitor()
        with warm_monitor:
            warm_metrics = [RunMetric(run_index=i, elapsed_s=await measure_once()) for i in range(1, runs + 1)]
        _apply_warm_memory(warm_metrics, warm_monitor, side)

        result = _assemble_result(
            db_name=db_name,
            client_name=client_name,
            api_style=api_style,
            query=query,
            mode=side,
            cold_metric=cold_metric,
            warm_metrics=warm_metrics,
            output_dir=output_dir,
        )
        plot(cold_monitor, output_dir)
        return result
    finally:
        await client.aclose()


def run_sync(
    *,
    db_name: str,
    client_name: str,
    api_style: Literal["sync", "async"],
    client: Any,
    query: Query,
    container_manager: Any,
    make_monitor: Callable[[], Any],
    measure_once: Callable[[], float],
    side: Side,
    plot: PlotFn,
    runs: int,
    output_dir: Path,
) -> BenchmarkResult:
    """Run one benchmark against a sync client and return the assembled result.

    The sync sibling of :func:`run_async`; the top-level dispatch invokes it via
    ``asyncio.to_thread`` so the body stays straight-line synchronous.
    """
    try:
        prepare_cold_sync(client, container_manager)

        cold_monitor = make_monitor()
        with cold_monitor:
            cold_elapsed = measure_once()
        cold_metric = _cold_metric(cold_elapsed, cold_monitor, side)

        warm_monitor = make_monitor()
        with warm_monitor:
            warm_metrics = [RunMetric(run_index=i, elapsed_s=measure_once()) for i in range(1, runs + 1)]
        _apply_warm_memory(warm_metrics, warm_monitor, side)

        result = _assemble_result(
            db_name=db_name,
            client_name=client_name,
            api_style=api_style,
            query=query,
            mode=side,
            cold_metric=cold_metric,
            warm_metrics=warm_metrics,
            output_dir=output_dir,
        )
        plot(cold_monitor, output_dir)
        return result
    finally:
        client.close()
