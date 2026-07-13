"""Neo4j server-time mechanism: Bolt ``ResultSummary`` fields.

The official ``neo4j`` Python driver returns a ``ResultSummary`` object
after every query whose ``result_available_after`` and
``result_consumed_after`` integer fields both report milliseconds
spent on the server: time from request received to first record sent,
and time from request received to last record sent, respectively. The
sum is the total wall-clock time the engine spent on the query
(including parsing and planning); dividing by 1000 yields the
``elapsed_s`` value the benchmark stores.

For string-form queries the timer relies on
``afetch_with_summary`` / ``fetch_with_summary``, siblings of the
protocol-conforming fetch that preserve the summary instead of
discarding it. The raw ``neo4j_async`` / ``neo4j_sync`` clients read
the summary straight off the driver session; the neomodel client's
``fetch_with_summary`` opens a session on the wrapped driver to do
the same, so the timer is unaware of whether the records came from a
raw ``session.run`` or a structured-node materialisation.

OGM callable-form queries have no reachable summary, because the OGM
consumes the driver response internally. The sync path times them
with a ``perf_counter`` wire-trip proxy (the OGM-tax measurement
against the raw-driver baseline); the async path raises, since the
async runner wires no async OGM callables.
"""

from typing import Any

from graphonauts.base.queries import NativeQuery


class Neo4jServerTimer:
    """Time a Neo4j query via Bolt ``ResultSummary`` timing fields."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        if not isinstance(native_query.query, str):
            # The OGM callable form (neomodel) is timed on the sync
            # path via a perf_counter proxy; the async path raises
            # because the async runner wires no async OGM callables.
            raise NotImplementedError(
                "OGM callable timing on the async path is not supported: the async "
                "runner wires no async OGM callables."
            )
        records, summary = await client.afetch_with_summary(native_query.query, params)
        elapsed_ms = (summary.result_available_after or 0) + (summary.result_consumed_after or 0)
        return elapsed_ms / 1000.0, records

    def measure_sync(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        """Sync sibling of :meth:`measure`.

        Used by the sync runner when ``client.api_style == "sync"``.
        Two paths:

        * String-form (neo4j_sync raw): the client exposes
          ``fetch_with_summary`` which runs the Cypher and returns
          ``(records, summary)`` from the synchronous driver
          session. ``result_available_after + result_consumed_after``
          in milliseconds is the engine-side time.
        * Callable-form (neomodel OGM): neomodel routes queries
          through its own ``neomodel.db.cypher_query`` machinery
          which discards the ``ResultSummary`` before returning to
          the caller, so the engine-reported timing is not
          recoverable from outside the OGM. Fall back to a
          ``perf_counter`` wire-trip proxy -- same trade-off the
          OrientDB / Memgraph sync timers use uniformly. The proxy
          is accurate to a couple of milliseconds on localhost
          Docker and is itself the OGM-tax measurement against the
          raw-driver baseline.
        """
        if isinstance(native_query.query, str):
            records, summary = client.fetch_with_summary(native_query.query, params)
            elapsed_ms = (summary.result_available_after or 0) + (summary.result_consumed_after or 0)
            return elapsed_ms / 1000.0, records

        import time
        from collections.abc import Callable
        from typing import cast

        sync_callable = cast(Callable[..., list[dict[str, Any]]], native_query.query)
        start = time.perf_counter()
        records = sync_callable(client, **params)
        elapsed_s = time.perf_counter() - start
        return elapsed_s, records
