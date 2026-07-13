"""Memgraph server-time mechanism: Bolt ``ResultSummary`` fields, with
``perf_counter`` fallback for the (currently-universal) case where Memgraph
declines to populate them.

Mechanism shape: Memgraph implements the Bolt protocol and answers via the
same official ``neo4j`` Python driver Neo4j uses, so the per-query summary
**should** carry ``result_available_after`` and ``result_consumed_after``
integers in milliseconds, summed and divided by 1000 to produce the
``elapsed_s`` the benchmark records -- the same path that works on Neo4j.

Bolt-fidelity finding (verified 2026-05-16 against Memgraph
``memgraph/memgraph:latest``, server identifying as
``Neo4j/v5.11.0 compatible graph database server - Memgraph``,
``neo4j`` Python driver 5.28.4): Memgraph leaves both timing fields as
``None`` for every query shape tested -- simple ``MATCH ... RETURN
count(*)``, multi-row property scans, sorted+paginated reads, and list-
predicate prefix searches all come back with
``result_available_after is None`` and ``result_consumed_after is None``.
The earlier implementation masked this with
``(summary.result_available_after or 0) + (summary.result_consumed_after or 0)``,
which silently collapsed every reading to ``0.0`` (visible in every
``results/benchmark/memgraph/neo4j_async/Q-S*/server/.../benchmark.json``
prior to this fix). The fields are not populated; this is engine-side,
not a driver or wire-version issue (the same driver works against
``neo4j:5.26.6-community`` and returns sub-millisecond integers).

Implementation: the string-query branch tries the summary path first
(so the engine-time mechanism resumes working automatically if a future
Memgraph release starts populating the fields), and falls back to a
``perf_counter`` measurement around the call when either field is
``None``. On localhost Docker the fallback adds a few milliseconds of
driver-iteration overhead above true engine time -- the same accuracy
trade-off the sync ``pymgclient`` / ``gqlalchemy`` siblings carry
unconditionally because mgclient never surfaces summary timing. The
trade-off is a known weak-observability limitation.

The timer requires ``MemgraphClient.afetch_with_summary``, the
counterpart to the existing ``afetch`` that preserves the
``ResultSummary`` so this branch can read (or detect the absence of)
its timing fields.

Callable-query branch on the async path: for any native query bound as
a Python callable rather than a plain Cypher string, the callable issues
its own fetch via the driver, so the ``ResultSummary`` is not visible to
this timer; the engine-time path used for string queries does not apply.
Such callables are timed with the same ``perf_counter`` proxy used for
the summary-field-absent string queries. (The catalog's Memgraph queries
are all plain strings today -- including Q-S3, an indexed range over
``Post.creationDate`` -- so this branch is a general fallback rather than
a path any current query exercises.)
"""

import time
from collections.abc import Callable, Coroutine
from typing import Any, cast

from graphonauts.base.queries import NativeQuery


class MemgraphServerTimer:
    """Time a Memgraph query via Bolt ``ResultSummary`` timing fields,
    with a ``perf_counter`` fallback for the case (currently universal
    on every Memgraph release tested) where the engine declines to
    populate ``result_available_after`` / ``result_consumed_after``."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        if isinstance(native_query.query, str):
            start = time.perf_counter()
            records, summary = await client.afetch_with_summary(native_query.query, params)
            available_after = summary.result_available_after
            consumed_after = summary.result_consumed_after
            if available_after is not None and consumed_after is not None:
                return (available_after + consumed_after) / 1000.0, records
            # Memgraph leaves these summary fields as ``None`` on every release
            # tested so far (see module docstring); fall back to a wall-clock
            # proxy so the reported elapsed_s stays meaningful rather than
            # silently collapsing to 0.0.
            return time.perf_counter() - start, records
        async_callable = cast(Callable[..., Coroutine[Any, Any, list[dict[str, Any]]]], native_query.query)
        start = time.perf_counter()
        records = await async_callable(client, **params)
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records

    def measure_sync(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        """Sync sibling -- ``perf_counter`` wire-trip proxy.

        Two sync Memgraph clients use this path: ``pymgclient`` (raw
        Bolt over the official C library, DB-API 2.0 compliant) and
        ``gqlalchemy`` (OGM atop pymgclient). Neither library exposes
        the engine's server-side execution time; pymgclient is the C
        library mgclient with no ``summary`` attribute on its cursor,
        and gqlalchemy inherits the same limitation.

        Same trade-off the OrientDB sync timer uses: ``perf_counter``
        around the wire call. On localhost Docker this proxy is
        within a couple of milliseconds of true server time for
        sub-millisecond queries. The async path above retains the
        Bolt ``ResultSummary``-based engine time because the
        ``neo4j_async`` adapter uses the official neo4j Python driver
        which does surface that field. Memgraph sync clients have a
        weaker observability surface than the async Bolt path, as with
        the OrientDB rationale.
        """
        import time
        from collections.abc import Callable
        from typing import cast

        start = time.perf_counter()
        if isinstance(native_query.query, str):
            records: list[dict[str, Any]] = client.fetch(native_query.query, params)
        else:
            sync_callable = cast(Callable[..., list[dict[str, Any]]], native_query.query)
            records = sync_callable(client, **params)
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records
