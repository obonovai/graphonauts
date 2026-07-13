"""Sync Dgraph client over pydgraph's synchronous surface.

pydgraph 25.x ships both ``DgraphClient`` (sync over ``grpc``)
and ``AsyncDgraphClient`` (async over ``grpc.aio``). The existing
``pydgraph_async`` adapter uses the latter; this adapter uses the
former so the sync-vs-async comparison stays on a single library.

Connection is lazy: the stub is built in ``connect()`` so the
synchronous protocol contract holds without deferring construction
the way the async client must.

The same callable-form Q-S1 used by the async client works here
unchanged because pydgraph's variable wire format
(``map<string, string>``) requires client-side inlining of the
integer ``person_id`` regardless of sync vs async.
"""

from typing import Any, ClassVar, Literal

import pydgraph

# gRPC caps an inbound message at 4 MiB by default. Whole-result-set captures
# for the larger catalogue queries -- every forum with its member count, or a
# friend-of-friend fan-out -- return payloads past that ceiling and would fail
# with RESOURCE_EXHAUSTED. The benchmark runs against a fixed dataset snapshot,
# so a generous static receive/send bound keeps each read a single round trip.
_MAX_MESSAGE_BYTES = 256 * 1024 * 1024
_CHANNEL_OPTIONS: list[tuple[str, int]] = [
    ("grpc.max_receive_message_length", _MAX_MESSAGE_BYTES),
    ("grpc.max_send_message_length", _MAX_MESSAGE_BYTES),
]


class DgraphSyncClient:
    """Sync Dgraph client over ``pydgraph.DgraphClient``."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {"host": "localhost:9080"}
        self._stub: pydgraph.DgraphClientStub | None = None
        self._client: pydgraph.DgraphClient | None = None

    def connect(self) -> None:
        if self._client is not None:
            return
        self._stub = pydgraph.DgraphClientStub(self.config["host"], options=_CHANNEL_OPTIONS)
        self._client = pydgraph.DgraphClient(self._stub)

    def reconnect(self) -> None:
        self.close()
        self.connect()

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Run a read-only DQL query, return the named-block result list."""
        if self._client is None:
            self.connect()
        assert self._client is not None
        txn = self._client.txn(read_only=True)
        try:
            response = txn.query(query, variables=params)
        finally:
            txn.discard()
        import json

        payload = json.loads(response.json)
        if not payload:
            return []
        first_block = next(iter(payload.values()))
        if isinstance(first_block, list):
            return [row for row in first_block if isinstance(row, dict)]
        return []

    def execute(self, query: str, params: dict[str, Any] | None = None) -> None:
        """Run a DQL query and discard the result."""
        self.fetch(query, params)

    def close(self) -> None:
        if self._stub is not None:
            try:
                self._stub.close()
            except Exception:
                pass
        self._stub = None
        self._client = None
