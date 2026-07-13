"""``graphonauts load <db>`` -- per-DB native ETL of LDBC SNB SF1 data.

Loading is per-database, not per-client: all client adapters for the same DB
connect to the same loaded instance. The loader uses the database's native
bulk-import tool wherever possible -- this gives a faithful "best-case" load and
is what real users do.

Indices are part of the loaded dataset, not the per-query benchmark: the loader
creates the full index set exactly once, typically after data ingest. Per-query
setup/teardown is **not** used in this project. See docs/loading/overview.md for
the cross-engine loading rationale.

The container is brought up by the user (``docker compose -f docker/<db>.compose.yml up -d``)
or by the loader itself if the loader's strategy requires control over startup
(Neo4j ``neo4j-admin database import`` is offline). Time and server memory
during ``aload()`` are recorded into ``results/load/<db>/<timestamp>/``.
"""

import asyncio
import time

import typer

from graphonauts.base.results import LoadResult
from graphonauts.commands import DB_MODULES, RESULTS_PATH
from graphonauts.commands._common import get_client, get_config, get_loader, timestamp
from graphonauts.utils import (
    ContainerManager,
    MultiServerMemoryMonitor,
    ServerMemoryMonitor,
    TimeMonitor,
    printer,
)


async def _load(db_name: str) -> None:
    config = get_config(db_name)
    client = get_client(db_name)
    loader = get_loader(db_name, client)

    printer.header(f"Loading LDBC SNB SF1 into {config.name}")
    printer.blank()

    primary_container = config.container_name if isinstance(config.container_name, str) else config.container_name[0]

    container_manager = ContainerManager(
        compose_path=config.compose_path,
        container_name=primary_container,
        health_check_indicators=config.health_check_indicators,
        health_check_timeout=config.health_check_timeout,
    )
    printer.task_start("Waiting for container to be healthy")
    container_manager.wait_for_healthy()
    printer.task_done("Waiting for container to be healthy")

    monitor: ServerMemoryMonitor | MultiServerMemoryMonitor
    if isinstance(config.container_name, str):
        monitor = ServerMemoryMonitor(container_name=config.container_name)
    else:
        monitor = MultiServerMemoryMonitor(container_names=config.container_name)

    with monitor as memory_monitor, TimeMonitor() as tm:
        await loader.aload()

    result_path = RESULTS_PATH / "load" / config.name / timestamp()
    # Per-entity timing is loader-specific: adapters that track per-spec
    # wall-clock expose it as ``_per_entity_seconds``; adapters that don't
    # fall through to the LoadResult default of an empty dict.
    per_entity_seconds = getattr(loader, "_per_entity_seconds", {})
    result = LoadResult(
        database=config.name,
        timestamp=time.time(),
        total_time_s=round(tm.elapsed_time_s, 6),
        memory_baseline_mb=round(memory_monitor.baseline_mb, 6),
        memory_peak_mb=round(memory_monitor.peak_mb, 6),
        memory_usage_mb=round(memory_monitor.memory_usage_mb, 6),
        per_entity_seconds=per_entity_seconds,
    )
    result.save(result_path)
    memory_monitor.plot(save_path=str(result_path / "memory.png"), show=False)
    if isinstance(memory_monitor, MultiServerMemoryMonitor):
        memory_monitor.plot_per_container(save_path=str(result_path / "memory_per_container.png"), show=False)

    printer.blank()
    printer.key_value("time", f"{tm.elapsed_time_s:.2f}s")
    printer.key_value(
        "memory",
        f"{memory_monitor.memory_usage_mb:.2f} MB "
        f"(baseline {memory_monitor.baseline_mb:.2f} MB, peak {memory_monitor.peak_mb:.2f} MB)",
    )
    printer.key_value("saved", str(result_path))


def load(
    db: str = typer.Argument(..., help=f"Database to load. One of: {', '.join(DB_MODULES)}"),
) -> None:
    """Load LDBC SNB SF1 data into the database via its native ETL tool."""
    asyncio.run(_load(db))
