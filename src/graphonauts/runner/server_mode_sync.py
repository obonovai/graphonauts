"""``--mode server`` runner for sync clients.

The sync sibling of :mod:`graphonauts.runner.server_mode_async`: identical
strategy (per-DB server timer, ``"server"`` memory side, ``memory.png`` plot)
but routed through the client's synchronous surface -- ``server_timer`` exposes
``measure_sync`` rather than ``measure``, and the shared engine's sync core
drives it. The function is synchronous; the top-level dispatch runs it via
``asyncio.to_thread`` so the typer command stays a single async entrypoint.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from graphonauts.base.queries import NativeQuery, Query
from graphonauts.base.results import BenchmarkResult
from graphonauts.runner._engine import plot_server, run_sync
from graphonauts.utils import ContainerManager


def run_server_mode_sync(
    *,
    db_name: str,
    client_name: str,
    api_style: Literal["sync", "async"],
    client: Any,
    query: Query,
    native_query: NativeQuery,
    server_timer: Any,
    container_manager: ContainerManager,
    server_monitor_factory: Callable[[], Any],
    runs: int,
    output_dir: Path,
) -> BenchmarkResult:
    """Run one ``--mode server`` sync benchmark, persist result + plot, return it."""

    def measure_once() -> float:
        elapsed, _ = server_timer.measure_sync(client, native_query, query.params)
        return float(elapsed)

    return run_sync(
        db_name=db_name,
        client_name=client_name,
        api_style=api_style,
        client=client,
        query=query,
        container_manager=container_manager,
        make_monitor=server_monitor_factory,
        measure_once=measure_once,
        side="server",
        plot=plot_server,
        runs=runs,
        output_dir=output_dir,
    )
