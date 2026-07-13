"""``--mode client`` runner for sync clients.

The sync sibling of :mod:`graphonauts.runner.client_mode_async`: identical
strategy (``TimeMonitor`` around the fetch, ``"client"`` memory side,
``client_memory.png`` plot) but routed through the client's synchronous surface
via the shared ``fetch_rows_sync`` dispatch (string-form and sync-callable OGM
queries alike). The function is synchronous; the top-level dispatch runs it via
``asyncio.to_thread`` so the ``TimeMonitor`` / ``ClientMemoryMonitor`` context
managers never touch an event loop.
"""

from pathlib import Path
from typing import Any, Literal

from graphonauts.base.queries import NativeQuery, Query
from graphonauts.base.results import BenchmarkResult
from graphonauts.runner._engine import plot_client, run_sync
from graphonauts.runner.execute import fetch_rows_sync
from graphonauts.utils import ClientMemoryMonitor, ContainerManager, TimeMonitor


def run_client_mode_sync(
    *,
    db_name: str,
    client_name: str,
    api_style: Literal["sync", "async"],
    client: Any,
    query: Query,
    native_query: NativeQuery,
    container_manager: ContainerManager,
    runs: int,
    output_dir: Path,
) -> BenchmarkResult:
    """Run one ``--mode client`` sync benchmark, persist result + plot, return it."""

    def measure_once() -> float:
        tm = TimeMonitor()
        tm.start()
        fetch_rows_sync(client, native_query, query.params)
        tm.stop()
        return tm.elapsed_time_s

    return run_sync(
        db_name=db_name,
        client_name=client_name,
        api_style=api_style,
        client=client,
        query=query,
        container_manager=container_manager,
        make_monitor=ClientMemoryMonitor,
        measure_once=measure_once,
        side="client",
        plot=plot_client,
        runs=runs,
        output_dir=output_dir,
    )
