# Loading overview

Every adapter loads the same LDBC SNB SF1 dataset, but each uses the fastest
native bulk-ingest path its engine exposes rather than issuing per-row inserts
through a driver. This document compares those paths side by side -- the tool,
the on-disk archive variant, when the schema is applied, how the load is
batched, whether temporal columns land in a native date type, and how
multi-valued (list) properties are handled. Six engines are fully benchmarked
(`neo4j`, `memgraph`, `arangodb`, `orientdb`, `nebulagraph`, `dgraph`),
`postgres` is the relational oracle the graph results are checked against, and
`gremlin` is load-only.

## Scope

This doc owns the cross-engine comparison and the shared loading concepts. For
adjacent topics, see the sibling docs instead of duplicating them here:

- Per-engine mechanics and gotchas: the per-DB loading docs --
  [postgres](postgres.md), [neo4j](neo4j.md), [memgraph](memgraph.md),
  [arangodb](arangodb.md), [orientdb](orientdb.md),
  [nebulagraph](nebulagraph.md), [dgraph](dgraph.md), [gremlin](gremlin.md).
- The dataset, its file layout, and the merged-FK / junction-file split:
  [dataset](../dataset.md).
- Temporal typing and the `+0000` offset handling shared by several loaders:
  [temporal](../temporal.md).
- Data-model quirks that make cross-engine equivalence non-trivial (empty
  string vs. `null`, list encodings, id namespacing):
  [inconsistencies](../inconsistencies.md).
- How the load is timed and how server memory is isolated during it:
  [server-time](../measurement/server-time.md),
  [server-memory](../measurement/server-memory.md).
- The overall adapter structure: [architecture](../architecture.md).

## Comparison matrix

`native-date?`: ✅ = temporal columns are stored in a first-class date/datetime
type; ≈ = stored as an ISO-8601 string because the engine has no native date
type. All eight adapters consume the **`StringDateFormatter`** archive family
(ISO-8601 timestamps such as `2010-02-14T15:32:10.447+0000`), declared per
adapter as `CSV_VARIANT` in each package's `__init__.py`; none of them consume
epoch-`long` archives.

| Engine | Tool / mechanism | Archive variant | Schema step | Batching | native-date? | List handling |
|---|---|---|---|---|---|---|
| postgres | asyncpg `copy_to_table` (libpq text/CSV `COPY`) | `CsvMergeForeign-StringDateFormatter` | DDL first (no indexes), indexes + `ANALYZE` after data | one `COPY` per CSV file | ✅ `TIMESTAMP WITH TIME ZONE` / `DATE` | junction tables (`person_email`, `person_speaks`) |
| neo4j | Cypher `LOAD CSV` (server reads bind-mounted CSVs) | `CsvCompositeMergeForeign-StringDateFormatter` | `UNIQUE` constraints before load, secondary indices after | `... IN TRANSACTIONS OF 5000 ROWS` | ✅ `datetime()` / `date()` | merged `;`-separated column -> `split()` list |
| memgraph | server-side `LOAD CSV` with `USING PERIODIC COMMIT` | `CsvCompositeMergeForeign-StringDateFormatter` | pre-load `:Label(id)` indices before, secondary after; `FREE MEMORY` per step; `CREATE SNAPSHOT` at end | `USING PERIODIC COMMIT 5000` | ✅ `datetime()` / `date()` | merged `;`-separated column -> `split()` list |
| arangodb | `arangoimport` CLI via `docker exec -i`, JSONL piped to stdin | `CsvCompositeMergeForeign-StringDateFormatter` | collections + secondary indices via `python-arango-async`; named graph after data | Python chunks of 10 000 rows, stdin drained per chunk | ≈ ISO-8601 string (`+0000` -> `Z`); no native date type | merged `;`-separated column -> JSON array |
| orientdb | `aioorient` binary protocol: multi-row `INSERT` (vertices) + `CREATE EDGE` scripts (edges) | `CsvCompositeMergeForeign-StringDateFormatter` | one schema script upfront: classes + PK `UNIQUE_HASH_INDEX` + secondary indices + cluster selection | 1 000 rows per `INSERT`; 5 000 edges per `BEGIN … COMMIT RETRY 100` script | ✅ `DATETIME` / `DATE` | `EMBEDDEDLIST STRING` |
| nebulagraph | `nebula-importer` run as a profile-gated compose service from generated YAML | `CsvCompositeMergeForeign-StringDateFormatter` | schema created by importer `hooks.before`; `CREATE … INDEX` + `REBUILD INDEX` + `SUBMIT JOB STATS` after data | importer-managed | ✅ `DATETIME` / `DATE` (loads offset-stripped staged CSVs) | merged `;`-separated column (importer) |
| dgraph | offline `dgraph bulk` on gzipped RDF N-Quads, staged via `docker cp` | `CsvMergeForeign-StringDateFormatter` | schema baked into `schema.txt`, applied by bulk during ingest | RDF staged in 50 000-row read chunks; bulk is one offline pass | ✅ `xs:dateTime` (`+0000` -> `+00:00`) | junction files -> repeated identical-predicate triples |
| gremlin | server-side Gremlin-Groovy scripts (one per CSV) | `CsvCompositeMergeForeign-StringDateFormatter` | none -- in-memory TinkerGraph is schemaless, no index admin | one script per file (whole file per request) | ✅ Groovy `iso()` / `isoD()` -> `Date` | list-cardinality vertex properties |

Sources: `adapters/postgres/load.py`, `adapters/neo4j/load.py`,
`adapters/memgraph/load.py`, `adapters/arangodb/load.py`,
`adapters/orientdb/load.py`, `adapters/nebulagraph/load.py`,
`adapters/dgraph/load.py`, `adapters/gremlin/load.py`, and each adapter's
`__init__.py` (`CSV_VARIANT`).

### Archive variant families

Two archive families appear, and the only difference that reaches the loader is
list handling:

- **`CsvMergeForeign`** (`postgres`, `dgraph`) ships Person's multi-valued
  `email` and `language` in dedicated junction files
  (`person_email_emailaddress_0_0.csv`, `person_speaks_language_0_0.csv`).
  Postgres `COPY`s them into `person_email` / `person_speaks` link tables
  (`adapters/postgres/load.py:70-71`); Dgraph makes one extra pass per junction
  file, emitting one repeated-predicate triple per row
  (`adapters/dgraph/load.py:409-416`, `552-553`).
- **`CsvCompositeMergeForeign`** (`neo4j`, `memgraph`, `arangodb`, `orientdb`,
  `nebulagraph`, `gremlin`) merges `email` and `language` into `person_0_0.csv`
  as `;`-separated columns. Each loader splits them into its engine's list type
  -- Cypher `split()` (`adapters/neo4j/load.py:156-157`,
  `adapters/memgraph/load.py:179-180`), a JSON array
  (`adapters/arangodb/load.py:268-272`, `395-396`), `EMBEDDEDLIST STRING`
  (`adapters/orientdb/load.py` schema + `email`/`language` props), or Groovy
  list-cardinality vertex properties (`adapters/gremlin/load.py:139-140`).

The [dataset](../dataset.md) doc covers the full file layout; the list-encoding
differences that matter for cross-engine equivalence are in
[inconsistencies](../inconsistencies.md).

## Shared concepts

### Why native bulk tools instead of driver inserts

The dataset is large enough (millions of edges at SF1) that shipping one
`INSERT` / `addV` / `addE` per row across the wire dominates load time. Each
adapter therefore uses the ingest path where the engine -- not the Python
client -- does the per-row work:

- **`postgres`** streams each CSV straight to the server in libpq's `COPY`
  format via asyncpg's `copy_to_table`; there is no client-side row parsing
  (`adapters/postgres/load.py:196-211`).
- **`neo4j`** and **`memgraph`** let the server read the bind-mounted CSV
  directly with `LOAD CSV`, so per-row data never crosses Bolt. Memgraph's
  module docstring records that an earlier client-side `UNWIND $rows`
  implementation took ~3× longer because every row was Bolt-serialized
  (`adapters/memgraph/load.py:1-9`).
- **`arangodb`** invokes the `arangoimport` CLI; its docstring notes this POSTs
  to the same `/_api/import` server endpoint the previous `import_bulk`
  implementation used, so server-side ingest is identical and only the
  client-side encoder/subprocess overhead differs
  (`adapters/arangodb/load.py:15-25`).
- **`orientdb`** replaced a per-config OETL pipeline that thrashed on hub
  vertices with Python-driven batched `INSERT` / `CREATE EDGE` over the binary
  protocol, resolving every edge endpoint to a literal RID from an in-memory
  map to avoid a server-side index probe per edge
  (`adapters/orientdb/load.py:1-52`).
- **`nebulagraph`** delegates to `nebula-importer`
  (`adapters/nebulagraph/load.py:1-38`), **`dgraph`** to the offline
  `dgraph bulk` posting-list builder (`adapters/dgraph/load.py:1-43`).
- **`gremlin`** has no bulk-import tool in gremlinpython, so it submits one
  self-contained Groovy script per CSV that the server JVM runs against the
  bind-mounted file -- "the same 'let the engine read the file' shape as Neo4j's
  `LOAD CSV`" -- because streaming ~20M `addV`/`addE` calls over the WebSocket
  "takes hours" (`adapters/gremlin/load.py:1-9`).

### Index / schema timing

The recurring pattern is: create only what edge ingest needs before the data
lands, add the rest after. Concretely, the `id` uniqueness/lookup structures go
in first so edge-ingest `MATCH` lookups are O(1) probes instead of full label
scans, and secondary (range/query) indices go in after all rows are present:

- `postgres`: DDL without indexes, `COPY`, then `INDEX_STATEMENTS` + `ANALYZE`
  (`adapters/postgres/load.py:137-157`).
- `neo4j`: `PRE_LOAD_CONSTRAINTS` before, `POST_LOAD_INDICES` after
  (`adapters/neo4j/load.py:512-530`).
- `memgraph`: `PRE_LOAD_INDICES` before, `POST_LOAD_INDICES` after, plus
  `FREE MEMORY` between steps and a final `CREATE SNAPSHOT`
  (`adapters/memgraph/load.py:507-531`).
- `nebulagraph`: indexes are created and `REBUILD`ed after ingest, then
  `SUBMIT JOB STATS` refreshes the count cache (`adapters/nebulagraph/load.py:138-145`).

Two engines fold schema into ingest rather than bracketing it: `dgraph` passes
`schema.txt` to bulk with `-s`, so indices are applied during the bulk pass
(`adapters/dgraph/load.py:36-43`, `662-691`); `orientdb` runs one schema script
(classes, PK indices, secondary indices, cluster selection) upfront before any
data (`adapters/orientdb/load.py:352-396`). `gremlin` has no schema step at all
-- the in-memory TinkerGraph is schemaless (`adapters/gremlin/load.py:1-27`).

### Cold-load memory isolation

The Dgraph adapter is the one place the load itself is structured around memory
measurement. Its `alpha` service is profile-gated behind `--profile runtime`,
so `docker compose up -d` starts only `zero`; the loader runs bulk in `zero`,
then brings `alpha` up afterward. The framework's `MultiServerMemoryMonitor`
aggregates memory across both containers -- alpha contributes 0 until it boots
(NotFound -> 0), then its full footprint after -- so the load delta correctly
captures alpha's startup cost (`adapters/dgraph/load.py:23-30`, `693-722`).
NebulaGraph profile-gates its importer container the same way
(`adapters/nebulagraph/load.py:232-264`). See
[server-memory](../measurement/server-memory.md) for how the monitor attributes
memory to the load interval.

### `docker cp` and stdin transfer tricks

The adapters that feed a native CLI need the data inside the container, and they
split on whether that CLI reads stdin:

- **stdin, no file on disk** -- `arangodb` pipes JSONL straight into
  `docker exec -i <container> arangoimport --file -`, with no intermediate
  disk write and no `docker cp` of large files; multi-output edge specs spawn N
  subprocesses and dispatch each row's per-output edges to the matching stdin,
  draining after each chunk to bound backpressure
  (`adapters/arangodb/load.py:1-37`, `121-150`, `199-265`).
- **`docker cp`, because the CLI wants a file** -- `dgraph bulk` has no stdin
  support, so the loader writes `snb.rdf.gz` + `schema.txt` to a host staging
  dir and `docker cp`s them into `zero`. Its docstring flags this as the same
  pattern that also sidesteps the Docker Desktop macOS bind-mount sync issue,
  where post-startup host writes are silently dropped through grpcfuse
  (`adapters/dgraph/load.py:16-21`, `637-660`). NebulaGraph likewise stages
  offset-stripped temporal CSVs to a bind-mounted directory the importer reads
  (`adapters/nebulagraph/load.py:194-227`).
- **bind mount, engine reads directly** -- `neo4j`, `memgraph`, and `gremlin`
  mount `data/raw` into the container and point the server's `LOAD CSV` /
  Groovy `new File(...)` at the mounted path, so no copy or stream is needed
  (`adapters/neo4j/load.py:16-19`, `adapters/memgraph/load.py:89-91`,
  `adapters/gremlin/load.py:60-73`).

### Batching units differ by engine

The "batching" column above is not a single knob -- each engine exposes a
different unit, and the constant is chosen per adapter:

- Row-transaction chunks in the query language: `neo4j`
  `IN TRANSACTIONS OF 5000 ROWS` (`CHUNK_ROWS = 5000`,
  `adapters/neo4j/load.py:62`); `memgraph` `USING PERIODIC COMMIT 5000`
  (`CHUNK_ROWS = 5_000`, `adapters/memgraph/load.py:77`).
- Client-side chunk size feeding a CLI/protocol: `arangodb`
  `CHUNK_ROWS = 10_000` (`adapters/arangodb/load.py:63`); `dgraph`
  `CHUNK_ROWS = 50_000` for RDF staging (`adapters/dgraph/load.py:67`).
- Separate vertex/edge chunk sizes: `orientdb` `CHUNK_VERTICES = 1000` and
  `CHUNK_EDGES = 5000`, each edge chunk shipped as one
  `BEGIN … COMMIT RETRY 100` script (`adapters/orientdb/load.py:90-109`).
- Per-file (no sub-file batching): `postgres` (`COPY` per file) and `gremlin`
  (one Groovy script per file).
- Importer-managed: `nebulagraph` batching lives in the generated importer
  YAML, not in the loader.

## Data-model note

Several loaders normalise empty-string fields to `null` (e.g. Memgraph
coalesces empty `content` to `NULL` to match the reference,
`adapters/memgraph/load.py:50-56`), and the two archive families encode Person's
`email` / `language` differently. These data-model quirks -- not the ingest
mechanism -- are what the cross-engine equivalence check has to reconcile; they
are documented in [inconsistencies](../inconsistencies.md).
