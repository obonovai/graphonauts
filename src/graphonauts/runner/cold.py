"""Cold-prep orchestration: restart container, drop OS cache, reconnect client.

Cold runs in this project mean two concrete steps executed in order
before the first measurement:

1. The container is restarted via
   ``ContainerManager.restart_and_wait``, which wraps four
   sub-steps into one atomic operation: ``docker compose restart``
   (drops the engine's in-memory page cache, plan cache, and
   buffer pool); a poll of container logs until the readiness
   indicators reappear; a host-side page-cache drop via a
   privileged Alpine sidecar (macOS Docker hosts run the engine in
   a Linux VM whose page cache is shared with the container,
   otherwise "cold" warm runs would still hit warm OS-level
   pages); and a wait for the cgroup memory reading to settle after
   that drop, so the cold baseline sampled immediately below
   reflects the true idle floor rather than the drop's transient
   spike.

2. The Python client reconnects. After a container restart any
   driver-side connection or pool is stale; ``areconnect()``
   closes the old state and re-establishes a fresh transport.
   Skipping this would either cause the first warm-run measurement
   to fail on a broken socket or fold reconnection cost into the
   cold timing.

``ContainerManager.restart_and_wait`` is synchronous; this function
wraps it in ``asyncio.to_thread`` so the runner's async event loop
stays responsive during the multi-second restart. The reconnect
itself is async.
"""

import asyncio
from typing import Any

from graphonauts.utils import ContainerManager


async def prepare_cold_async(client: Any, container_manager: ContainerManager) -> None:
    """Restart container (with cache drop) and reconnect the async client."""
    await asyncio.to_thread(container_manager.restart_and_wait)
    await client.areconnect()


def prepare_cold_sync(client: Any, container_manager: ContainerManager) -> None:
    """Restart container (with cache drop) and reconnect the sync client.

    Sync sibling of :func:`prepare_cold_async`. Used by the sync
    runner when ``api_style == "sync"``. The sync runner itself is
    invoked via ``asyncio.to_thread`` from the top-level async
    dispatch, so a synchronous body here is the natural fit -- no
    inner event loop needs to be threaded through.
    """
    container_manager.restart_and_wait()
    client.reconnect()
