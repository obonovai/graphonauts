"""gremlinpython wrapped as a ``BaseClientAsync``.

The "sync stays sync, async stays async" policy (see docs/architecture.md)
allows a wrapped-async exception for drivers that ship no usable native async
surface.
``gremlinpython``'s script client (``gremlin_python.driver.client.Client``)
is blocking -- ``submit(...).all().result()`` -- and its async internals are
private, so this client bridges every call through ``asyncio.to_thread``,
exactly like the NebulaGraph wrapped-async client.

The client submits Gremlin-Groovy *scripts* (not bytecode): the loader ships
whole CSV-ingest scripts to run inside the server JVM, and the verify queries
are Groovy expressions returning ``[[count: <long>]]`` so ``afetch`` yields
the ``[{"count": n}]`` shape the verify harness expects.
"""

import asyncio
from typing import Any, ClassVar, Literal

# Module import (not ``from ... import Client``): commands/_common.get_client
# discovers the adapter's client by scanning the module for the first class
# whose name ends in "Client", and gremlinpython's own ``Client`` would
# shadow ``GremlinClient`` in that scan.
import gremlin_python.driver.client as gremlin_driver

from graphonauts.adapters.gremlin import GREMLIN_URL, TRAVERSAL_SOURCE


class GremlinClient:
    """Async-fronted gremlinpython script client.

    Construction is cheap (no network I/O); ``connect()`` is a no-op for
    protocol compatibility and the underlying ``Client`` -- whose constructor
    opens the WebSocket connection pool -- is built lazily inside
    ``asyncio.to_thread`` on the first awaited call.
    """

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self) -> None:
        self._client: gremlin_driver.Client | None = None

    # ------------------------------------------------------------------
    # BaseClientAsync protocol
    # ------------------------------------------------------------------

    def connect(self) -> None:
        """Protocol hook -- no network I/O. See class docstring."""

    async def areconnect(self) -> None:
        await self.aclose()
        await self._ensure_client()

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        return await self.asubmit(query, bindings=params)

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        rows = await self.asubmit(query, bindings=params)
        return [row if isinstance(row, dict) else {"value": row} for row in rows]

    async def aclose(self) -> None:
        if self._client is not None:
            client = self._client
            self._client = None
            await asyncio.to_thread(client.close)

    # ------------------------------------------------------------------
    # Loader-side hook (not part of the protocol; used by GremlinLoader)
    # ------------------------------------------------------------------

    async def asubmit(
        self,
        script: str,
        *,
        bindings: dict[str, Any] | None = None,
        timeout_ms: int | None = None,
    ) -> list[Any]:
        """Submit a Gremlin-Groovy script and return the fully drained result.

        ``timeout_ms`` becomes the per-request ``evaluationTimeout``, which
        overrides the server default; the loader passes a generous value so
        whole-CSV-file ingest scripts are never killed mid-run.
        """
        client = await self._ensure_client()
        request_options = {"evaluationTimeout": timeout_ms} if timeout_ms is not None else None

        def _run() -> list[Any]:
            result_set = client.submit(script, bindings=bindings, request_options=request_options)
            return list(result_set.all().result())

        return await asyncio.to_thread(_run)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    async def _ensure_client(self) -> gremlin_driver.Client:
        if self._client is None:
            self._client = await asyncio.to_thread(gremlin_driver.Client, GREMLIN_URL, TRAVERSAL_SOURCE)
        return self._client
