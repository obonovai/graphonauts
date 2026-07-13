# Server-side query time

In `--mode server`, graphonauts measures how long each database engine spends executing a single benchmark query and stores that value as a `float` in seconds (`elapsed_s`) on every `RunMetric`. The value comes from a per-database "server timer" (`src/graphonauts/adapters/<db>/server_timer.py`). Five engines expose an engine-native timing field that the timer reads and converts to seconds; two engines (OrientDB always, Memgraph on every release tested) expose no usable field, so their timers fall back to a `time.perf_counter()` wall-clock proxy around the wire call. This document explains, per database, what field is read, its unit and conversion, what is included versus excluded, whether the result is pure server time, and where the number is a proxy rather than an engine measurement.

## Scope

This doc owns server-side timing only. Adjacent topics live in sibling docs:

- Client-side wall-clock timing (`--mode client`): [client-time.md](client-time.md).
- The benchmark query set and canonical ids (Q-S1, Q-G2, ...): [queries.md](../queries.md).
- Server-side memory measurement in the same run: [server-memory.md](server-memory.md).
- How the two modes and the runner fit together: [architecture.md](../architecture.md).

## How the runner drives a server timer

Both server-mode runners (`runner/server_mode_async.py`, `runner/server_mode_sync.py`) are thin wrappers over the shared engine: they define a `measure_once` closure that calls the timer once, and hand it to the engine, which prepares a cold state (container restart, cache drop, reconnect), runs one cold measurement, then runs `runs` warm measurements. The single timer call inside each `measure_once` is:

- Async clients: `await server_timer.measure(client, native_query, query.params)` (`runner/server_mode_async.py::run_server_mode_async`).
- Sync clients: `server_timer.measure_sync(client, native_query, query.params)` (`runner/server_mode_sync.py::run_server_mode_sync`).

Every timer returns a `tuple[float, list[dict[str, Any]]]`: `(elapsed_s, records)`. The wrapper's `measure_once` keeps only `elapsed_s` (the records are discarded in server mode; cross-DB result equivalence is done from `--mode client` JSONs) and the shared engine wraps it in a `RunMetric(run_index=..., elapsed_s=...)` (`runner/_engine.py::run_async`). The cold value populates `cold`; the warm values feed `compute_summary`, which reports mean, median, p95, stdev, min, and max over the warm `elapsed_s` list (`runner/stats.py`). The unit at this public boundary is always seconds, so each timer converts its native unit before returning.

### String queries vs callables

A `NativeQuery.query` is either a native query string (raw drivers) or a callable `(client, **params) -> records` used by OGM adapters (`base/queries.py:84-116`). Every timer branches on `isinstance(native_query.query, str)`. The string branch is where engine-native timing is available; the callable branch generally cannot see the engine's response object because the callable consumes it internally, so most timers fall back to a `perf_counter` proxy for callables (Postgres and the Neo4j async path are exceptions -- they raise `NotImplementedError` instead, see the per-database notes). This means an engine's server-mode number can be engine-native for its string-form queries and a proxy for its callable-form queries; the split is per query, not per database.

## Per-database mechanism

The glyphs mean: ✅ engine-native server time; ≈ wall-clock proxy (not pure server time); ➖ not applicable / raises.

| Database | Field / API (string-query path) | Native unit | Conversion to `elapsed_s` | Pure server time? | Callable-form path |
|---|---|---|---|---|---|
| Postgres | `plan["Execution Time"] + plan["Planning Time"]` from `EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS)` | ms | `/ 1000.0` | ✅ (execution + planning) | ➖ raises `NotImplementedError` |
| Neo4j | `summary.result_available_after + summary.result_consumed_after` (Bolt `ResultSummary`) | ms | `/ 1000.0` | ✅ | ➖ async raises; sync uses `perf_counter` |
| Memgraph | Bolt `ResultSummary` if populated, else `perf_counter` fallback | ms (or s for fallback) | `/ 1000.0` for summary; none for fallback | ≈ proxy on every release tested (fields are `None`) | ≈ `perf_counter` |
| ArangoDB | `cursor.statistics.execution_time` (AQL cursor stats) | s | none | ✅ (parsing + planning + execution) | ≈ `perf_counter` |
| Dgraph | `response.latency.processing_ns` (gRPC `Latency` protobuf) | ns | `/ 1e9` | ✅ processing component only (parsing/encoding/timestamp excluded) | ≈ `perf_counter` |
| NebulaGraph | `ResultSet.latency()` (`latency_in_us`) | µs | `/ 1e6` | ✅ graphd-reported (see async `to_thread` note) | ≈ `perf_counter` |
| OrientDB | none -- `perf_counter` around the wire call | s | none | ≈ proxy (engine exposes no per-query field) | ≈ `perf_counter` |

### Memgraph and OrientDB lead the honesty caveats

Two engines do not report a usable server-side time; their server-mode numbers are wall-clock proxies and are not directly comparable to the engine-native numbers from the other five.

**Memgraph** implements Bolt and answers via the same official `neo4j` Python driver as Neo4j, so the `ResultSummary` *should* carry `result_available_after` and `result_consumed_after`. The timer tries that path first (`adapters/memgraph/server_timer.py:75-81`) so the mechanism resumes automatically if a future release populates the fields. The module docstring records that, verified 2026-05-16 against `memgraph/memgraph:latest` (identifying as `Neo4j/v5.11.0 compatible ... Memgraph`, `neo4j` driver 5.28.4), both fields come back `None` for every query shape tested, so in practice the timer always takes the `perf_counter` fallback (`adapters/memgraph/server_timer.py:82-86`). An earlier implementation used `(x or 0) + (y or 0)`, which silently collapsed every reading to `0.0`; the fallback replaces that so `elapsed_s` stays meaningful. The sync Memgraph clients (`pymgclient`, `gqlalchemy`) never expose summary timing at all, so `measure_sync` is unconditionally a `perf_counter` wire-trip proxy (`adapters/memgraph/server_timer.py::measure_sync`). On localhost Docker this proxy adds a few milliseconds of driver-iteration overhead above true engine time.

**OrientDB** exposes no per-query execution time on either its binary protocol or its REST JSON. The `PROFILE <command>` SQL extension returns per-step microsecond timings but uses the command's result slot for the plan, so obtaining both timing and records would need two executions per query, doubling cache footprint and contaminating the cold-run measurement. The timer therefore uses `time.perf_counter()` around the wire call for both `measure` and `measure_sync`, across all clients (`adapters/orientdb/server_timer.py::measure`, `adapters/orientdb/server_timer.py::measure_sync`). On localhost Docker the network component is sub-millisecond and result deserialization is small relative to engine compute, so the proxy is within a couple of milliseconds of true server time for most queries -- but OrientDB's server-mode number is the same wire trip as client-mode minus row decoding, so the two modes look closer than for the other engines. This is a known observability limitation, not a bug.

### Postgres

`EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS) <query>` is prepended to the query string and sent through asyncpg's fetch path (`adapters/postgres/server_timer.py:51-54`). The single result row's `QUERY PLAN` column holds the JSON plan tree; the top-level plan node carries `Execution Time` and `Planning Time`, both in milliseconds. The timer sums them and divides by 1000 (`adapters/postgres/server_timer.py:62`).

- **Planning time is included by design.** Cold-cache runs pay real plan-cache-miss cost; excluding planning would under-report the cold/warm gap the benchmark exists to characterise.
- **`BUFFERS` is diagnostic only** (per-node shared/hit/miss block counts) and is not surfaced in the stored result.
- **Returned records are the plan, not query rows.** `EXPLAIN ANALYZE` runs the query for timing but yields only the plan; the data rows are discarded server-side. This is fine in server mode because records are discarded anyway.
- Postgres has no OGM tier, so a callable `NativeQuery` raises `NotImplementedError` (`adapters/postgres/server_timer.py:49-50`).

### Neo4j

The official `neo4j` driver returns a Bolt `ResultSummary` whose `result_available_after` (request received -> first record ready) and `result_consumed_after` (request received -> last record sent) are integers in milliseconds. The timer relies on `afetch_with_summary` / `fetch_with_summary`, siblings of the plain fetch that preserve the summary instead of discarding it, sums the two fields, and divides by 1000 (`adapters/neo4j/server_timer.py:52-54`, `adapters/neo4j/server_timer.py:84-86`). This includes server-side parsing and planning (they precede the first record). The code guards each field with `or 0` against a `None`.

Callable-form (neomodel OGM):
- **Async path raises** `NotImplementedError` -- the async runner wires no async OGM callables (`adapters/neo4j/server_timer.py:43-51`).
- **Sync path falls back to a `perf_counter` proxy** because neomodel's `cypher_query` machinery discards the `ResultSummary` before returning (`adapters/neo4j/server_timer.py::measure_sync`).

### ArangoDB

Every AQL cursor carries `extra.stats.executionTime`, the server's total query time in **seconds** (not milliseconds -- a different unit from the Bolt drivers), covering parsing, planning, and execution as a single number ArangoDB does not break apart. The timer bypasses the records-only fetch path and drives the cursor directly so it can read the stats: `cursor = await client.db.aql.execute(...)`, then `elapsed_s = float(cursor.statistics.execution_time or 0.0)` (`adapters/arangodb/server_timer.py:63-65`). The sync path (`python-arango`) reads the same value via `cursor.statistics()`, which returns `dict | None` with the wire's `executionTime` normalised to `execution_time` (`adapters/arangodb/server_timer.py:87-95`). No unit conversion is applied because the value is already in seconds. OGM callables (async and sync) fall back to a `perf_counter` proxy because the cursor handle is consumed inside the callable (`adapters/arangodb/server_timer.py:44-57`, `adapters/arangodb/server_timer.py::measure_sync`).

### Dgraph

Every gRPC response carries a `Latency` protobuf with five nanosecond fields: `parsing_ns` (DQL parse), `processing_ns` (query execution), `encoding_ns` (server-side result serialisation), `assign_timestamp_ns` (transaction timestamp acquisition), and `total_ns`. The timer reads **`processing_ns` only** and divides by `1e9` (`adapters/dgraph/server_timer.py:52`, `adapters/dgraph/server_timer.py:102`), because that maps most cleanly to engine execution; encoding and timestamp acquisition are delivery and concurrency-control costs. The trade-off is that cold-cache parsing cost is not captured; the module docstring notes this is a small fraction on LDBC SNB read queries at SF1 and that switching to `parsing_ns + processing_ns` is a one-line change. The timer wraps its own read-only transaction (`txn(read_only=True)`, discarded in a `finally`) so the runner does not need to know Dgraph's transaction model (`adapters/dgraph/server_timer.py:47-51`, `adapters/dgraph/server_timer.py:97-101`). Callable-form (Q-S1, which inlines an int id client-side) falls back to a `perf_counter` proxy because the response is consumed inside the callable (`adapters/dgraph/server_timer.py:62-78`).

### NebulaGraph

Each `ResultSet` carries `latency_in_us`, the time graphd reports for processing the query server-side; the client wraps it as `ResultSet.latency()`. The timer reads it and divides by `1e6` (`adapters/nebulagraph/server_timer.py:69-71`). The sibling `whole_latency()` -- which includes client decode time -- is deliberately not used.

- The async wrapped client (`nebula3_wrapped_async`) runs the synchronous Thrift call inside `asyncio.to_thread` (`adapters/nebulagraph/server_timer.py:59-73`). The graphd-reported `latency()` value itself excludes that bridging overhead, so `elapsed_s` on the async string path is the same engine-time channel as the sync path; the `to_thread` "wrapping tax" shows up in `--mode client` wall-clock, not in this server-time value.
- The sync client reads the same field via `fetch_with_latency` with no `to_thread` step (`adapters/nebulagraph/server_timer.py:112-114`).
- Callable-form (Q-S1's VID-prefixed lookup, Q-S3's client-side ISO conversion) falls back to a `perf_counter` proxy because the `ResultSet` is consumed inside the callable (`adapters/nebulagraph/server_timer.py:85-92`, `adapters/nebulagraph/server_timer.py:115-118`).

## Cross-engine comparability caveats

- **Not all "server time" measures the same span.** Postgres, Neo4j, and ArangoDB include planning; Dgraph reports processing only (parsing and encoding excluded); NebulaGraph reports graphd's end-to-end processing. Comparisons across engines are comparisons of each engine's own definition of server time, not a single normalized quantity.
- **Two engines are proxies, not engine measurements.** OrientDB (always) and Memgraph (every release tested, plus all sync Memgraph clients) report a `perf_counter` wall-clock proxy that includes wire and driver-iteration overhead. Their server-mode numbers sit a few milliseconds above true engine time on localhost Docker and should be read as approximate.
- **Callable-form queries are proxies even on engines that otherwise report engine time.** Any query bound as a callable (OGM adapters, and a handful of raw-driver queries that must inline a value client-side) is timed with `perf_counter`, so a single database can mix engine-native and proxy timings across its query set.

## When to update this file

- A driver release renames a field (most likely Neo4j / Memgraph on a Bolt version bump).
- A new engine version starts surfacing a previously-missing field (most likely OrientDB, or Memgraph populating the Bolt summary) -- the timer's summary-first structure means the engine-native path resumes automatically, but the caveats here should be revised.
- The choice of which latency component to read changes (e.g. Dgraph moving from `processing_ns` to `parsing_ns + processing_ns`).
