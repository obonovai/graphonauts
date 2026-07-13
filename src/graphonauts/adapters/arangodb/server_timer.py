"""ArangoDB server-time mechanism: cursor ``extra.stats.executionTime``.

Every AQL cursor ArangoDB returns carries an ``extra`` dict whose
``stats.executionTime`` field reports the server's total query time
in seconds (not milliseconds -- different unit from the Bolt drivers).
The number includes parsing, planning, and execution; ArangoDB does
not break the components apart in the public statistics.

``python-arango-async`` surfaces the field as
``cursor.statistics.execution_time``. Driving the cursor via the
existing client surface would consume records first and then discard
the cursor (``afetch`` returns the list); to keep the timing path
isolated from the records path the timer bypasses ``afetch`` and
issues the AQL directly against the database handle, awaiting the
cursor itself so it can read the stats before / alongside hydration.

The OGM tier for ArangoDB (``python_arango_async_pydantic``) is a
pydantic-models layer over the same async driver, so the timer's
behaviour is unchanged for it: the underlying cursor is identical
regardless of how downstream Python code unpacks the rows. That
adapter's client exposes the database handle and emits the same AQL,
so this timer answers correctly for it without modification. The
OGM's ``QueryCallable`` queries consume the cursor handle inside the
callable, so the callable branch below cannot read cursor stats and
falls back to a ``perf_counter`` proxy; raw AQL string queries take
the cursor-stats path.
"""

from typing import Any

from graphonauts.base.queries import NativeQuery


class ArangoDBServerTimer:
    """Time an ArangoDB query via the AQL cursor's ``stats.executionTime``."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        if not isinstance(native_query.query, str):
            # The pydantic OGM adapter's Q-S1 is a callable; the
            # async path falls back to a perf_counter proxy
            # because the cursor handle is consumed inside the
            # callable. Cursor stats remain available on the raw
            # async string path below.
            import time
            from collections.abc import Awaitable
            from typing import cast

            start = time.perf_counter()
            records_async = await cast(Awaitable[list[dict[str, Any]]], native_query.query(client, **params))
            elapsed_s = time.perf_counter() - start
            return elapsed_s, records_async
        # Driving the cursor directly: ``client.afetch`` would lose the
        # cursor handle the stats live on. Lazy-connect mirrors what
        # ``afetch`` does internally.
        if client.db is None:
            await client.aconnect()
        cursor = await client.db.aql.execute(native_query.query, bind_vars=params or {})
        records: list[dict[str, Any]] = [doc async for doc in cursor]
        elapsed_s = float(cursor.statistics.execution_time or 0.0)
        return elapsed_s, records

    def measure_sync(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        """Sync sibling for the sync ``python-arango`` client.

        ``python-arango`` exposes the same cursor + ``statistics``
        shape as its async sibling, just synchronously: the
        ``ArangoDBClient`` (sync) holds a ``StandardDatabase``
        whose ``aql.execute`` returns a cursor with
        ``cursor.statistics.execution_time`` in seconds.
        """
        from typing import cast

        if isinstance(native_query.query, str):
            if client.db is None:
                client.connect()
            cursor = client.db.aql.execute(native_query.query, bind_vars=params or {})
            records_str: list[dict[str, Any]] = list(cursor)
            # python-arango exposes ``statistics`` as a method returning
            # ``dict | None`` (not the typed ``QueryExecutionStats``
            # object the async sibling returns); the key is normalised
            # from the wire's ``executionTime`` to ``execution_time``.
            stats = cursor.statistics() or {}
            elapsed_s = float(stats.get("execution_time") or 0.0)
            return elapsed_s, records_str

        # Sync OGM callable form -- same perf_counter proxy
        # rationale as the async branch above.
        import time

        start = time.perf_counter()
        records_cb = cast(list[dict[str, Any]], native_query.query(client, **params))
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records_cb
