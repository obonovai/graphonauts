"""``--mode server`` runner for async clients.

Configures the shared cold/warm engine (:mod:`graphonauts.runner._engine`) for
server-mode measurement: the measurement is the per-DB ``server_timer.measure``
(engine-only execution time), the memory side is ``"server"``, and the cold
window renders as ``memory.png`` (plus ``memory_per_container.png`` for
multi-container DBs). Client-side memory stays ``None`` here; ``--mode client``
is the dual path that exercises that surface.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from graphonauts.base.queries import NativeQuery, Query
from graphonauts.base.results import BenchmarkResult
from graphonauts.runner._engine import plot_server, run_async
from graphonauts.utils import ContainerManager


async def run_server_mode_async(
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
    """Run one ``--mode server`` async benchmark, persist result + plot, return it."""

    async def measure_once() -> float:
        elapsed, _ = await server_timer.measure(client, native_query, query.params)
        return float(elapsed)

    return await run_async(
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
