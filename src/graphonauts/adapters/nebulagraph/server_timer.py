"""NebulaGraph server-time mechanism: graphd-reported ``latency_in_us``.

NebulaGraph's Thrift response surfaces a ``latency_in_us`` integer
field on every ``ResultSet`` -- the time graphd reports for processing
the query end-to-end on the server side. The python client wraps it
in a ``ResultSet.latency()`` method that returns the same microsecond
integer; the sibling ``ResultSet.whole_latency()`` includes client
decode time and is not what the server-only mode wants.

Dividing by 1e6 converts microseconds to seconds, matching the unit
contract every other server timer in this project follows. The same
engine-time channel feeds both client surfaces:

* The wrapped-async client (``nebula3_wrapped_async``) bridges the
  synchronous Thrift call into the asyncio loop via
  ``asyncio.to_thread`` inside ``afetch``; the timer simply asks the
  client to issue the query and unpacks the returned object's
  latency afterwards. The ``to_thread`` overhead is part of what
  this timer reports for that surface and is itself a benchmark
  finding (the wrapping tax).
* The native-sync client (``nebula3_sync``) reads the same
  ``latency_in_us`` via its ``fetch_with_latency`` helper, with no
  ``to_thread`` step. The sync-vs-wrapped-async delta the project
  measures is exactly the latency difference these two paths
  surface.

The cached ``SHOW STATS`` shortcut the verify command uses (the
``STAT:<entity>`` sentinel) is unrelated to query timing: those are
verify-only metadata accesses, not benchmark targets. Benchmark
queries always carry real nGQL strings.
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any, cast

import nebula3.gclient.net as nebula_net

from graphonauts.adapters.nebulagraph import PASSWORD, SPACE_NAME, USERNAME
from graphonauts.base.queries import NativeQuery


class NebulaGraphServerTimer:
    """Time a NebulaGraph query via the ``ResultSet.latency()`` microsecond field."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        if isinstance(native_query.query, str):
            await client._ensure_pool()
            pool: nebula_net.ConnectionPool = client._pool
            use_space = client._use_space
            query_str: str = native_query.query

            def _execute() -> tuple[float, list[dict[str, Any]]]:
                with pool.session_context(USERNAME, PASSWORD) as session:
                    if use_space:
                        session.execute(f"USE {SPACE_NAME}")
                    if params:
                        result = session.execute_parameter(query_str, params)
                    else:
                        result = session.execute(query_str)
                    if not result.is_succeeded():
                        raise RuntimeError(f"NebulaGraph query failed: [{result.error_code()}] {result.error_msg()}")
                    latency_us = result.latency()
                    rows = _resultset_to_dicts(result)
                    return latency_us / 1e6, rows

            return await asyncio.to_thread(_execute)

        # Callable form -- the ResultSet holding latency_in_us is consumed
        # inside the callable and unreachable here, so fall back to a
        # perf_counter wire-trip proxy. This is the same trade-off the
        # OrientDB timer uses always; it shows up on NebulaGraph's Q-S1
        # because the Person tag has no ``id`` property
        # (VID encodes the id with a ``person_`` prefix) so the lookup uses
        # the callable form. String-form parameterised nGQL on other
        # canonical queries hits the latency-accurate path above. The proxy
        # is accurate to within a couple of milliseconds on localhost
        # Docker.
        start = time.perf_counter()
        # The nebula client is async; the QueryCallable union also admits a
        # plain-list return for sync clients. The nebula timer only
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
        """Sync sibling -- ``latency_in_us`` for strings, ``perf_counter`` proxy for callables.

        String-form queries route through ``client.fetch_with_latency``
        which returns the graphd-reported microsecond latency alongside
        the rows -- the same engine-time channel the async path uses.
        Callable-form queries (Q-S1's VID-prefixed lookup and Q-S3's
        client-side ISO conversion) consume the ``ResultSet`` inside
        the callable and so are unreachable here; the fallback is the
        same ``perf_counter`` wire-trip proxy the async sibling uses
        for callables. Localhost Docker keeps this within a couple of
        milliseconds of true server time for sub-millisecond queries.
        """
        if isinstance(native_query.query, str):
            elapsed_s, rows = client.fetch_with_latency(native_query.query, params)
            return cast(float, elapsed_s), cast(list[dict[str, Any]], rows)
        start = time.perf_counter()
        sync_callable = cast(Callable[..., list[dict[str, Any]]], native_query.query)
        records = sync_callable(client, **params)
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records


def _resultset_to_dicts(result: Any) -> list[dict[str, Any]]:
    """Convert a nebula3 ``ResultSet`` into ``list[dict[str, Any]]``.

    Mirror of the unwrapping helper used in the nebula3 sync client; kept
    local to the timer module so the timer file is self-contained.
    """
    keys = result.keys()
    rows: list[dict[str, Any]] = []
    for row_idx in range(result.row_size()):
        wrappers = result.row_values(row_idx)
        rows.append({key: _unwrap(wrappers[i]) for i, key in enumerate(keys)})
    return rows


def _unwrap(value: Any) -> Any:
    if value.is_null() or value.is_empty():
        return None
    if value.is_int():
        return value.as_int()
    if value.is_string():
        return value.as_string()
    if value.is_bool():
        return value.as_bool()
    if value.is_double():
        return value.as_double()
    if value.is_date():
        return value.as_date()
    if value.is_datetime():
        return value.as_datetime()
    return str(value)
