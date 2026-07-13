"""Protocols defining the database client interface for sync and async adapters.

The design principle is **sync stays sync, async stays async** -- there is no
wrapper layer hiding the API style (see docs/architecture.md). The runner has two
execution paths and picks based on each adapter's declared ``api_style``. Two
protocols are defined here so that mypy can statically distinguish the two surfaces:

- ``BaseClientAsync`` -- adapters that expose a native async API (asyncpg,
  ``neo4j`` async driver, ``python-arango-async``, ``aioorient``,
  ``pydgraph`` async, etc.). Methods prefixed ``a`` for clarity.
- ``BaseClientSync`` -- adapters that expose only a sync API (``pymgclient``,
  ``neomodel``, ``gqlalchemy``, ``python-arango`` sync, ``pyorientdb``,
  ``pydgraph`` sync, ``nebula3-python``, plus the wrapped-async exception).

Both surfaces are exercised in practice; each adapter declares its ``api_style``
and the runner dispatches on it (async clients run natively, sync clients run
through ``asyncio.to_thread``).

Both protocols use ``@runtime_checkable`` for defensive ``isinstance()`` checks
in the CLI layer.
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


@runtime_checkable
class BaseClientSync(Protocol):
    """Sync client interface."""

    def connect(self) -> None:
        """Initialise the driver."""
        ...

    def reconnect(self) -> None:
        """Close the existing connection and establish a new one."""
        ...

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        """Execute a query without returning a structured result set."""
        ...

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Execute a query and return all result records as dicts."""
        ...

    def close(self) -> None:
        """Close the driver and release resources."""
        ...
