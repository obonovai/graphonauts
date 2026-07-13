"""``--mode client`` runner for async clients.

Configures the shared cold/warm engine (:mod:`graphonauts.runner._engine`) for
client-mode measurement: each measurement is a ``TimeMonitor`` bracket around
``afetch_rows`` (end-to-end wall-clock including driver overhead, wire transit,
and result hydration -- what a real Python application experiences), the memory
side is ``"client"`` (Python-process RSS via ``ClientMemoryMonitor``), and the
cold window renders as ``client_memory.png``. Server-side memory stays ``None``
here; ``--mode server`` is the dual path that exercises that surface.

Both string-form and callable-form (OGM) native queries are dispatched through
the shared ``afetch_rows`` helper; the runner discards the rows since it needs
only the timing. Cold runs in-process (no subprocess), so cold client memory is
the delta from the runner's in-process baseline to the first-query peak.
"""

from pathlib import Path
from typing import Any, Literal

from graphonauts.base.queries import NativeQuery, Query
from graphonauts.base.results import BenchmarkResult
from graphonauts.runner._engine import plot_client, run_async
from graphonauts.runner.execute import afetch_rows
from graphonauts.utils import ClientMemoryMonitor, ContainerManager, TimeMonitor


async def run_client_mode_async(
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
    """Run one ``--mode client`` async benchmark, persist result + plot, return it."""

    async def measure_once() -> float:
        tm = TimeMonitor()
        tm.start()
        await afetch_rows(client, native_query, query.params)
        tm.stop()
        return tm.elapsed_time_s

    return await run_async(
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
