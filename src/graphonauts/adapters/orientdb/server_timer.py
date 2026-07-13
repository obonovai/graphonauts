"""OrientDB server-time mechanism: wire round-trip proxy via ``perf_counter``.

OrientDB does not surface a per-query execution time on either its
binary protocol response or its REST JSON. The binary codec carries
record bytes and metadata but no latency field; the REST status
endpoint's ``lastExecutionTime`` is a cache statistic, not a
per-query measurement. The ``PROFILE <command>`` SQL extension does
return per-step microsecond timings but uses the command's result
slot for the plan, requiring a second execution to obtain the
records -- doubling cache footprint and contaminating the cold-run
measurement.

The pragmatic and honest alternative used here is
``time.perf_counter()`` around the wire call. On localhost Docker the
network component is sub-millisecond and result deserialisation is
small compared with engine compute, so this proxy is within a couple
of milliseconds of true server time for most queries. The limitation
itself -- OrientDB's observability surface is quieter than its peers --
is part of the qualitative comparison.

The proxy is identical across all four OrientDB clients (``aioorient``
binary, ``pyorientdb`` sync, ``aiohttp_rest`` REST, and the
``aioorient_ogm`` OGM tier), because they all conform to the framework's
client protocol and the timer treats them generically. When a future
OrientDB release exposes a structured execution-time field, this file is
the single place to switch over.
"""

import time
from typing import Any

from graphonauts.base.queries import NativeQuery


class OrientDBServerTimer:
    """Time an OrientDB query via a ``perf_counter`` wire-trip proxy."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        start = time.perf_counter()
        if isinstance(native_query.query, str):
            records = await client.afetch(native_query.query, params)
        else:
            from collections.abc import Awaitable
            from typing import cast

            records = await cast(Awaitable[list[dict[str, Any]]], native_query.query(client, **params))
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records

    def measure_sync(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        """Sync sibling for the sync ``pyorientdb`` client.

        Same wire-trip proxy story as the async path -- OrientDB
        exposes no per-query server time, and the proxy is the
        cleanest honest measurement available.
        """
        from typing import cast

        start = time.perf_counter()
        if isinstance(native_query.query, str):
            records = cast(list[dict[str, Any]], client.fetch(native_query.query, params))
        else:
            records = cast(list[dict[str, Any]], native_query.query(client, **params))
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records
