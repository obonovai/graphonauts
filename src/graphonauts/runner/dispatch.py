"""Top-level benchmark dispatch: resolve adapter, build monitors, pick mode.

``run_benchmark`` is the single function the typer ``benchmark``
command calls. It does the discovery wiring (config, client,
queries, server timer, container manager, server-memory monitor),
narrows on the requested ``mode``, and forwards to the matching inner
runner (``run_server_mode_async`` or ``run_client_mode_async``).

Every client is async, so the whole tool runs on one async path: the
runners await the client's ``afetch`` / the server timer's ``measure``
directly, with no thread bridge.
"""

from pathlib import Path
from typing import Any, Literal

from graphonauts.base.queries import get_query
from graphonauts.base.results import BenchmarkResult
from graphonauts.commands import DB_MODULES
from graphonauts.commands._common import get_client, get_config, get_queries, get_server_timer, load_adapter
from graphonauts.runner.client_mode_async import run_client_mode_async
from graphonauts.runner.server_mode_async import run_server_mode_async
from graphonauts.utils import ContainerManager, MultiServerMemoryMonitor, ServerMemoryMonitor


async def run_benchmark(
    *,
    db_name: str,
    client_name: str | None,
    query_id: str,
    mode: Literal["server", "client"],
    runs: int,
    output_dir: Path,
) -> BenchmarkResult:
    """Resolve discovery, build monitors, dispatch to the matching runner."""
    if db_name not in DB_MODULES:
        raise ValueError(f"Unknown database: {db_name}. Available: {', '.join(DB_MODULES)}")

    adapter = load_adapter(db_name)
    resolved_slug: str = client_name or adapter.DEFAULT_CLIENT
    config = get_config(db_name)
    client = get_client(db_name, resolved_slug)

    canonical_query = get_query(query_id)
    native_query = get_queries(db_name, resolved_slug)[query_id]
    server_timer = get_server_timer(db_name)

    primary_container = config.container_name if isinstance(config.container_name, str) else config.container_name[0]
    container_manager = ContainerManager(
        compose_path=config.compose_path,
        container_name=primary_container,
        health_check_indicators=config.health_check_indicators,
        health_check_timeout=config.health_check_timeout,
    )

    def server_monitor_factory() -> Any:
        # A fresh monitor per phase (cold, warm) so each phase records
        # its own baseline / peak / usage independently. Reusing one
        # monitor across phases would let .start() overwrite the cold
        # data before the runner could snapshot it.
        if isinstance(config.container_name, str):
            return ServerMemoryMonitor(container_name=config.container_name)
        return MultiServerMemoryMonitor(container_names=config.container_name)

    if mode == "server":
        return await run_server_mode_async(
            db_name=db_name,
            client_name=resolved_slug,
            client=client,
            query=canonical_query,
            native_query=native_query,
            server_timer=server_timer,
            container_manager=container_manager,
            server_monitor_factory=server_monitor_factory,
            runs=runs,
            output_dir=output_dir,
        )

    # Client mode tracks only the Python process's RSS via
    # ClientMemoryMonitor; the server's memory is left to ``--mode server``.
    return await run_client_mode_async(
        db_name=db_name,
        client_name=resolved_slug,
        client=client,
        query=canonical_query,
        native_query=native_query,
        container_manager=container_manager,
        runs=runs,
        output_dir=output_dir,
    )
