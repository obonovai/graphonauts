"""Neo4j server-time mechanism: Bolt ``ResultSummary`` fields.

The official ``neo4j`` Python driver returns a ``ResultSummary`` object
after every query whose ``result_available_after`` and
``result_consumed_after`` integer fields both report milliseconds
spent on the server: time from request received to first record sent,
and time from request received to last record sent, respectively. The
sum is the total wall-clock time the engine spent on the query
(including parsing and planning); dividing by 1000 yields the
``elapsed_s`` value the benchmark stores.

For string-form queries the timer relies on ``afetch_with_summary``, a
sibling of the protocol-conforming fetch that preserves the summary
instead of discarding it: the ``neo4j_async`` client reads the summary
straight off the driver session.

Callable-form queries would have no reachable summary (a wrapping layer
would consume the driver response internally) and no current client wires
one, so :meth:`measure` raises if it ever receives one.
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
            # No current client wires a callable-form query; the engine
            # summary is unreachable through a wrapping layer, so reject it.
            raise NotImplementedError(
                "Callable-form query timing is not supported: every client's "
                "queries are native Cypher strings."
            )
        records, summary = await client.afetch_with_summary(native_query.query, params)
        elapsed_ms = (summary.result_available_after or 0) + (summary.result_consumed_after or 0)
        return elapsed_ms / 1000.0, records
