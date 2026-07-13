"""Dgraph async client over pydgraph's native-async surface.

pydgraph 25.2 ships ``AsyncDgraphClient`` / ``AsyncDgraphClientStub`` /
``AsyncTxn`` on top of ``grpc.aio``. This module satisfies the framework's
``BaseClientAsync`` surface by consuming that API directly -- no
``asyncio.to_thread`` bridge and no per-call OS thread switch. Every RPC
runs through the same event loop the caller is already in.

The async stub holds a ``grpc.aio`` channel, which is bound to the event
loop in which it was constructed. To keep construction inside the running
loop (and avoid the "channel attached to a different loop" footgun that
trips when the client object is built at adapter-import time, outside any
``asyncio.run``), the sync ``connect()`` is a no-op marker; the real wiring
happens lazily in ``aconnect()`` on first I/O. ``OrientDBClient`` uses the
same shape for the same reason -- the synchronous ``connect()`` hook in
the protocol must not touch a coroutine-only resource.

The bulk loader in ``load.py`` does not use this client. ``dgraph bulk``
is a separate offline ingest path invoked via ``docker exec`` against the
zero container, and pydgraph has no equivalent online API. This client
carries both the verify count queries and the read-side benchmarks; both
benefit fully from dropping the threaded bridge.
"""

import json
from typing import Any, ClassVar, Literal

import pydgraph

DEFAULT_HOST = "localhost:9080"

# gRPC caps an inbound message at 4 MiB by default. Whole-result-set captures
# for the larger catalogue queries -- every forum with its member count, or a
# friend-of-friend fan-out -- return payloads well past that ceiling and would
# otherwise fail with RESOURCE_EXHAUSTED. The benchmark runs against a fixed
# dataset snapshot, so a generous static receive/send bound keeps each read a
# single round trip without introducing pagination the other adapters do not use.
_MAX_MESSAGE_BYTES = 256 * 1024 * 1024
_CHANNEL_OPTIONS: list[tuple[str, int]] = [
    ("grpc.max_receive_message_length", _MAX_MESSAGE_BYTES),
    ("grpc.max_send_message_length", _MAX_MESSAGE_BYTES),
]


class DgraphClient:
    """Async-native pydgraph client.

    Holds an ``AsyncDgraphClient`` over a single ``AsyncDgraphClientStub``.
    Connection is lazy: the stub is built inside the event loop on first
    I/O. ``aclose()`` releases the underlying ``grpc.aio`` channel by
    delegating to ``AsyncDgraphClient.close()``, which iterates over and
    closes each child stub it was given.
    """

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {"host": DEFAULT_HOST}
        self._stub: pydgraph.AsyncDgraphClientStub | None = None
        self._client: pydgraph.AsyncDgraphClient | None = None

    def connect(self) -> None:
        """No-op marker satisfying the synchronous ``connect`` contract.

        The async stub construction is deferred to :meth:`aconnect` so the
        ``grpc.aio`` channel lives inside the running event loop. Calling
        a sync ``connect`` from outside any loop and then attempting an
        ``await client.afetch(...)`` from a different loop would otherwise
        fail at first RPC.
        """
        return None

    async def aconnect(self) -> None:
        """Build the async stub + client. Idempotent.

        Construction is cheap (no network I/O until the first RPC), so
        repeated calls just short-circuit. The host string is the same
        ``host:port`` shape the sync stub used, so caller-supplied
        ``config`` dicts do not need to change.
        """
        if self._client is not None:
            return
        self._stub = pydgraph.AsyncDgraphClientStub(self.config["host"], options=_CHANNEL_OPTIONS)
        self._client = pydgraph.AsyncDgraphClient(self._stub)

    async def areconnect(self) -> None:
        """Close the existing stub and build a fresh one.

        ``BaseClientAsync`` protocol method. The runner calls it inside
        ``prepare_cold_async`` after the container restart so the next
        cold measurement starts from a fresh ``grpc.aio`` channel --
        otherwise the stub holds a stale connection to a container
        that just rebooted, and the first RPC fails with a connection
        reset.
        """
        await self.aclose()
        await self.aconnect()

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Run a read-only DQL query, return the named-block result list.

        Dgraph queries return JSON shaped as ``{"<block>": [...rows...],
        ...}``. The verify harness expects ``[{"count": int}]`` from a
        single-block query; we flatten the first block's rows into that
        list. Multi-block queries are explicitly out of scope here -- the
        verify queries only emit one block each.
        """
        if self._client is None:
            await self.aconnect()
        assert self._client is not None

        txn = self._client.txn(read_only=True)
        try:
            res = await txn.query(query, variables=params)
        finally:
            await txn.discard()
        payload = json.loads(res.json)
        if not payload:
            return []
        # Dgraph returns one named block per top-level alias; verify
        # queries only have one. Return its rows.
        first_block = next(iter(payload.values()))
        if isinstance(first_block, list):
            return [row for row in first_block if isinstance(row, dict)]
        return []

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> None:
        """Run a DQL query and discard the result.

        Used by tests and orchestration paths that don't care about the
        response payload.
        """
        await self.afetch(query, params)

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.close()
        self._stub = None
        self._client = None

    # --- Schema mutation helpers ---

    async def aalter_schema(self, schema: str) -> None:
        """Submit a DQL schema string via the alter RPC.

        The bulk loader applies the schema through ``-s schema.txt`` on
        ``dgraph bulk`` rather than this RPC, so this helper serves callers
        that evolve the schema against a live alpha (e.g. tests, incremental
        migrations).
        """
        if self._client is None:
            await self.aconnect()
        assert self._client is not None
        await self._client.alter(pydgraph.Operation(schema=schema))

    async def adrop_all(self) -> None:
        """Drop all data and schema. Used to reset between bulk runs."""
        if self._client is None:
            await self.aconnect()
        assert self._client is not None
        await self._client.alter(pydgraph.Operation(drop_all=True))
