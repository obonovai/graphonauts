"""Protocol defining the async database client interface.

Every adapter in the suite exposes a native or wrapped async API, so a single
``BaseClientAsync`` protocol describes the surface the runner drives (asyncpg,
the ``neo4j`` async driver, ``python-arango-async``, ``aioorient``, ``pydgraph``
async, and the two wrapped-sync clients that present an async surface via an
internal ``asyncio.to_thread`` bridge). Methods are prefixed ``a`` for clarity.

The protocol is ``@runtime_checkable`` for defensive ``isinstance()`` checks in
the CLI layer.
"""

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class BaseClientAsync(Protocol):
    """Async client interface.

    ``connect()`` is intentionally synchronous because driver construction
    typically performs no network I/O; actual connection setup is deferred to
    the first awaited operation.
    """

    def connect(self) -> None:
        """Initialise the driver. No network I/O."""
        ...

    async def areconnect(self) -> None:
        """Close the existing connection and establish a new one."""
        ...

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        """Execute a query without returning a structured result set."""
        ...

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Execute a query and return all result records as dicts."""
        ...

    async def aclose(self) -> None:
        """Close the driver and release resources."""
        ...
