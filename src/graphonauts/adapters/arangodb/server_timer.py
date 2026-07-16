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

A native query bound as a callable rather than an AQL string consumes
the cursor handle inside the callable, so the callable branch below
cannot read cursor stats and falls back to a ``perf_counter`` proxy;
raw AQL string queries take the cursor-stats path. (The catalog's
ArangoDB queries are all AQL strings today, so that branch is a general
fallback rather than a path any current query exercises.)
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
            # A callable-form query consumes the cursor handle inside
            # the callable, so the async path falls back to a
            # perf_counter proxy. Cursor stats remain available on the
            # raw AQL string path below.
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
