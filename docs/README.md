# Graphonauts documentation

This directory documents how the Graphonauts benchmark is built and how it measures what it
measures. The project loads the **LDBC SNB SF1** dataset into six graph databases (Neo4j,
Memgraph, ArangoDB, OrientDB, Dgraph, NebulaGraph) plus a **PostgreSQL** relational baseline
-- and a load-only **Gremlin/TinkerGraph** adapter -- then benchmarks a shared 28-query
catalogue. For installation, the CLI, and running the benchmark, see the
[project README](../README.md).

Every document here is written against the source code and cites the files it describes.

## Suggested reading order

1. [architecture.md](architecture.md) -- the mental model: how adapters, clients, the runner, and the monitors fit together, and where results land.
2. [dataset.md](dataset.md) -- what the data *is*: the LDBC SNB SF1 schema, entity/edge cardinalities, and the CSV archive variants.
3. [loading/overview.md](loading/overview.md) -- how the data gets in, compared across engines, then the per-engine detail.
4. [measurement/](measurement/server-time.md) -- how time and memory are obtained (the core methodology).
5. [queries.md](queries.md) -- what gets benchmarked: the 28-query catalogue and the support matrix.
6. [inconsistencies.md](inconsistencies.md) + [temporal.md](temporal.md) -- where the engines diverge, and how cross-engine correctness is still verified.

## Map

### Foundations
- **[architecture.md](architecture.md)** -- repo layout; the adapter-per-database + client-per-driver pattern; adapter discovery; the runner matrix (cold/warm × server/client × async/sync); the memory/time monitors; the `results/` output hierarchy.
- **[dataset.md](dataset.md)** -- LDBC SNB SF1: the 8 entity types and their edges, exact SF1 cardinalities, temporal vs multi-valued vs integer-year columns, and the two `StringDateFormatter` CSV archive variants.

### Loading
- **[loading/overview.md](loading/overview.md)** -- cross-engine comparison of load mechanisms and the concepts they share.
- Per engine: [postgres](loading/postgres.md) · [neo4j](loading/neo4j.md) · [memgraph](loading/memgraph.md) · [arangodb](loading/arangodb.md) · [orientdb](loading/orientdb.md) · [nebulagraph](loading/nebulagraph.md) · [dgraph](loading/dgraph.md) · [gremlin](loading/gremlin.md) (load-only).

### Measurement
- **[measurement/server-time.md](measurement/server-time.md)** -- per-database server-side timing (engine-native fields vs wall-clock proxy), units, and what each does/doesn't include.
- **[measurement/server-memory.md](measurement/server-memory.md)** -- Docker-stats sampling, the page-cache adjustment, baseline/peak/delta, and multi-container aggregation.
- **[measurement/client-time.md](measurement/client-time.md)** -- the `perf_counter` wall-clock path and cold-vs-warm phasing.
- **[measurement/client-memory.md](measurement/client-memory.md)** -- `psutil` RSS polling and why not `getrusage`.

### Data model & correctness
- **[queries.md](queries.md)** -- the 28-query catalogue, categories, SF1-locked parameters, per-query semantics, and the cross-engine support/verification matrix.
- **[inconsistencies.md](inconsistencies.md)** -- the divergence catalogue: datetime storage, list/multi-valued properties, edge-property storage, ID handling, null/empty handling, reserved-word renames, and query-layer gaps -- and how the comparison fold neutralises each.
- **[temporal.md](temporal.md)** -- the two-layer temporal contract (idiomatic storage + the canonical epoch-ms UTC fold) and its verification.
