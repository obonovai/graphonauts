"""PostgreSQL server-time mechanism: ``EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS)``.

The timer prepends the ``EXPLAIN`` clause to the canonical query string,
sends it via asyncpg's regular fetch path, and parses the JSON plan
tree returned in the single ``QUERY PLAN`` column of the only result
row. The plan's ``Execution Time`` and ``Planning Time`` fields both
report milliseconds; their sum, converted to seconds, is the value the
benchmark stores as ``elapsed_s`` for one server-mode run.

Including planning time in the measurement is deliberate. Cold-cache
runs really do pay plan-cache miss cost, so excluding planning would
under-report the cold/warm gap the benchmark exists to characterise.
If a downstream consumer wants the components separated, the raw plan
is recoverable from the persisted client-mode JSON; this timer's
contract is a single ``elapsed_s`` float and rows for the runner to
attach to the ``RunMetric``.

The records returned from ``measure`` are the ``EXPLAIN`` output (the
plan), not the underlying query's actual result rows. EXPLAIN ANALYZE
runs the query for timing but only yields the plan as output -- the
data rows are discarded server-side. Cross-DB result equivalence
reads from client-mode JSONs which carry the actual rows.

Postgres has no OGM tier in this project, so the timer rejects
callable native queries with a clear ``NotImplementedError`` if one
ever reaches it. The catalog binding for Postgres always carries
strings.

The ``BUFFERS`` clause is included for diagnostic value (per-node
shared/hit/miss block counts surface caching anomalies during
investigation) at no measurable cost.
"""

import json
from typing import Any

from graphonauts.base.queries import NativeQuery


class PostgresServerTimer:
    """Time a Postgres query via ``EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS)``."""

    async def measure(
        self,
        client: Any,
        native_query: NativeQuery,
        params: dict[str, Any],
    ) -> tuple[float, list[dict[str, Any]]]:
        if not isinstance(native_query.query, str):
            raise NotImplementedError("Postgres has no OGM tier; callable native queries are not handled here.")
        rows = await client.afetch(
            f"EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS) {native_query.query}",
            params,
        )
        plan_value = rows[0]["QUERY PLAN"]
        # asyncpg deserialises JSON columns to native dict/list, but EXPLAIN
        # returns TEXT (not JSONB) when the column is named ``QUERY PLAN``,
        # so we json.loads defensively if a string comes back.
        if isinstance(plan_value, str):
            plan_value = json.loads(plan_value)
        plan = plan_value[0]
        elapsed_s = (plan["Execution Time"] + plan["Planning Time"]) / 1000.0
        return elapsed_s, rows
