"""Dgraph server-time mechanism: ``Response.latency.processing_ns``.

Every gRPC response from Dgraph carries a ``Latency`` protobuf message
with five nanosecond-precision fields: ``parsing_ns`` (DQL parse),
``processing_ns`` (query execution), ``encoding_ns`` (server-side
result serialisation), ``assign_timestamp_ns`` (transaction timestamp
acquisition), and ``total_ns`` (sum of the others). The timer reads
``processing_ns`` because that maps most cleanly to "the engine
executing the query" -- the encoding and timestamp components are
delivery and concurrency-control costs rather than engine compute.

This choice is the most defensible engine-only number Dgraph exposes,
but it does mean cold-cache parsing cost is not captured here; on
LDBC SNB read queries that's a vanishingly small fraction at SF1.
Switching to ``parsing_ns + processing_ns`` (or even ``total_ns -
encoding_ns - assign_timestamp_ns``) is a single-line change in this
file if a future investigation finds parsing material; the notes
file records the rationale either way.

The timer wraps a read-only transaction internally so the runner
doesn't have to know about Dgraph's transaction model. The
``client.afetch`` path opens-and-discards a read-only txn per call;
this timer mirrors that shape so cold/warm benchmarking matches what
the client-mode runner would do.
"""

import json
import time
from collections.abc import Awaitable
from typing import Any, cast

from graphonauts.base.queries import NativeQuery


class DgraphServerTimer:
    """Time a Dgraph query via the gRPC response's ``latency.processing_ns``."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        if isinstance(native_query.query, str):
            if client._client is None:
                await client.aconnect()
            txn = client._client.txn(read_only=True)
            try:
                response = await txn.query(native_query.query, variables=params)
            finally:
                await txn.discard()
            elapsed_s = response.latency.processing_ns / 1e9
            payload = json.loads(response.json)
            if not payload:
                return elapsed_s, []
            first_block = next(iter(payload.values()))
            records: list[dict[str, Any]] = (
                [row for row in first_block if isinstance(row, dict)] if isinstance(first_block, list) else []
            )
            return elapsed_s, records

        # Callable form -- the Response object holding latency.processing_ns
        # is consumed inside the callable and unreachable here, so fall back
        # to a perf_counter wire-trip proxy. This is the same trade-off the
        # OrientDB timer uses always; it applies to Dgraph's Q-S1 because the
        # variable wire format (dict[str, str]) forces client-side inlining
        # of the int id. The remaining queries are string queries and hit the
        # latency-accurate path above. The proxy is accurate to within a
        # millisecond or two on localhost Docker.
        start = time.perf_counter()
        # The dgraph client is async; the QueryCallable union also admits a
        # plain-list return for the sync client. The dgraph async timer only
        # serves the async path, so narrow with a cast rather than carry a
        # runtime isinstance check that's never false here.
        records = await cast(Awaitable[list[dict[str, Any]]], native_query.query(client, **params))
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records

    def measure_sync(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        """Sync sibling for the sync ``pydgraph`` client.

        Sync ``pydgraph`` exposes the same ``txn(read_only=True).query``
        shape as the async client; the response object still carries
        the ``Latency`` protobuf with ``processing_ns``. Callable form
        falls back to ``perf_counter`` for the same reason as the
        async path -- the response is consumed inside the callable.
        """
        if isinstance(native_query.query, str):
            if client._client is None:
                client.connect()
            txn = client._client.txn(read_only=True)
            try:
                response = txn.query(native_query.query, variables=params)
            finally:
                txn.discard()
            elapsed_s = response.latency.processing_ns / 1e9
            payload = json.loads(response.json)
            if not payload:
                return elapsed_s, []
            first_block = next(iter(payload.values()))
            records: list[dict[str, Any]] = (
                [row for row in first_block if isinstance(row, dict)] if isinstance(first_block, list) else []
            )
            return elapsed_s, records

        start = time.perf_counter()
        records = cast(list[dict[str, Any]], native_query.query(client, **params))
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records
