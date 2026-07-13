# OrientDB loading

OrientDB ingests the LDBC SNB SF1 dataset through a Python-driven bulk loader that talks the binary protocol directly, bypassing OrientDB ETL (OETL). Vertices load as multi-row `INSERT ... VALUES` statements whose server-assigned RIDs are captured into in-memory `id -> RID` maps; edges then resolve both endpoints against those maps and ship as batched `BEGIN; CREATE EDGE ...; COMMIT RETRY 100;` scripts, so the server does no index probe per edge. Vertex classes load eight-at-a-time and edge classes load concurrently across all 23 canonical relationships, made safe by a flat one-class-per-relationship edge schema plus a compose-level flag that forces edge adjacency lists into external SBTreeBonsai storage. The loader is implemented in [`src/graphonauts/adapters/orientdb/load.py`](../../src/graphonauts/adapters/orientdb/load.py) with schema constants in [`src/graphonauts/adapters/orientdb/_shared/schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) and CSV layouts in [`src/graphonauts/adapters/orientdb/_shared/csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py).

## Scope

This document owns how OrientDB loads SF1. For adjacent topics see the sibling docs:

- Dataset layout, entity/edge counts, and the LDBC schema: [dataset](../dataset.md).
- Data-model quirks (reserved-word collisions, multi-valued Person columns, the reply-of split): [inconsistencies](../inconsistencies.md) -- mentioned briefly here, described in depth there.
- Temporal encoding across engines: [temporal](../temporal.md).
- Cross-engine loading strategy and comparison: [loading overview](overview.md).
- Wall-time and memory measurement methodology: [server-time](../measurement/server-time.md), [server-memory](../measurement/server-memory.md).

## Engine, image, and ports

| Property | Value | Source |
|---|---|---|
| Image | `orientdb:3.2` | [`docker/orientdb.compose.yml`](../../docker/orientdb.compose.yml) L3 |
| Container name | `orientdb-graphonaut` | compose L4 |
| Binary protocol port | `2424` | compose L6 |
| REST / Studio port | `2480` | compose L7 |
| Server timezone | `TZ=UTC` | compose L26 |
| JVM heap | `-Xms4G -Xmx12G` | compose L31 |
| RidBag storage flag | `-DridBag.embeddedToSbtreeBonsaiThreshold=-1` | compose L31 |
| Container memory limit | `16G` | compose L42-43 |

The binary port (2424) carries the `aioorient` load/query traffic; the REST port (2480) is used only to seed the admin `OUser` row (see [Load mechanism](#load-mechanism)). Readiness is a compose-level TCP probe against port 2424 (`echo > /dev/tcp/localhost/2424`), because the OrientDB Java server emits no reliable "ready" log line (compose L32-39; [`src/graphonauts/adapters/orientdb/__init__.py`](../../src/graphonauts/adapters/orientdb/__init__.py) L46-54).

## CSV archive variant

The adapter loads the **`CsvCompositeMergeForeign-StringDateFormatter`** archive ([`__init__.py`](../../src/graphonauts/adapters/orientdb/__init__.py) L59), the same variant Neo4j and Memgraph consume. Two consequences of this variant shape the loader:

- **`StringDateFormatter`** ships `creationDate` / `joinDate` as ISO-8601 strings with a `+0000` offset. The loader parses these into Python `datetime` / `date` objects and lets `aioorient`'s typed-parameter encoder store them as native OrientDB `DATETIME` / `DATE` (millisecond precision), rather than as raw epoch `LONG` values ([`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L49-62). The container runs `TZ=UTC` so the timezone-naive `DATETIME` is unambiguous ([`__init__.py`](../../src/graphonauts/adapters/orientdb/__init__.py) L64-65).
- **`CompositeMergeForeign`** bundles per-entity foreign keys directly into each vertex row (Person carries `place`; Post carries `creator`, `forumId`, `place`; Comment carries `creator`, `place`, and exactly one of `replyOfPost` / `replyOfComment`) and merges Person's multi-valued `email` and `language` into `person_0_0.csv` as semicolon-separated strings ([`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L1-13). The FK columns are omitted from the vertex property list and re-emerge as edges in the edge phase; the merged multi-value columns are split back into Python lists.

CSVs are read positionally with the on-disk header line skipped (`csv.reader(..., delimiter="|")` then `next(reader)`), because column position is unambiguous where a header name repeats -- `person_knows_person_0_0.csv` has `Person.id` in two columns ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L122-143). The loader reads the CSVs directly from the host filesystem via `csv.reader`; it does not use the compose data bind-mount (that mount exists for the retired OETL path and is read-only).

## Load mechanism

The loader drives ingest **directly from Python over the binary protocol using `aioorient`** (the project author's async binary-protocol client), rather than OETL. OETL was abandoned because its per-row parallel workers thrash on hub vertices -- every `forum_hasMember` row touches the same Forum, every `comment_hasTag` row touches one of a few thousand Tags -- and edge throughput at Comment scale was unacceptable even with `parallel: true`, `tx: false`, `wal: false`, and `maxRetries: 100` ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L1-16). The Python path removes both the per-row Java overhead and the per-row index probe that made OETL's `edge` transformer expensive.

The design rests on four ideas ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L14-52):

1. **One SQL statement per round trip.** `OrientDBClient.aexecute` routes to `aioorient.Database.command` (single-page path, DDL and inserts); `OrientDBClient.ascript` routes to `aioorient.Database.script` on a separate batch pool ([`aioorient/client.py`](../../src/graphonauts/adapters/orientdb/aioorient/client.py) L147-190). Chunk size therefore sets the round-trip count.
2. **In-memory `id -> RID` maps.** Every multi-row `INSERT INTO X (cols) VALUES (...), (...)` returns one `OResult` per inserted record with `OResult.rid` populated; the loader zips these back against the input chunk and stores `id -> RID` per vertex class ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L421-448). Edges then resolve every FK to a literal `#cluster:position` with no server-side index probe -- the central win over OETL.
3. **Batched edge scripts.** Each chunk of edges becomes a `BEGIN; CREATE EDGE ... FROM #X:Y TO #A:B [SET ...]; ...; COMMIT RETRY 100;` script ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L523-545). Endpoint RIDs embed inline (they are server-generated tokens, not user data); edge property values pass through named `:param` placeholders ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L225-251).
4. **Class-level parallelism.** Vertex classes have no within-load dependencies (FK columns are deferred to the edge phase), so all eight load concurrently; edges parallelise across canonical classes (see [Batching, parallelism, tuning](#batching-parallelism-tuning)).

The whole load runs inside one `async with self:` block so the framework's `TimeMonitor` and `ServerMemoryMonitor` observe a single contiguous interval ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L302-315). It proceeds in four phases:

| Phase | What happens | Code |
|---|---|---|
| Bootstrap | `client.aconnect()` opens the server-level `aioorient.Client`, idempotently creates the database via `CREATE DATABASE ... PLOCAL GRAPH` if absent, seeds the admin `OUser` row over REST, then enters a database-scoped session | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L342-350; [`aioorient/client.py`](../../src/graphonauts/adapters/orientdb/aioorient/client.py) L80-140 |
| Schema DDL | One `ALTER DATABASE DATETIMEFORMAT` command, then one `ascript` with every class, property, index, and cluster-selection statement | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L352-396 |
| Vertex load | Eight `asyncio.gather` tasks stream their CSVs in chunks and capture RIDs | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L402-448 |
| Edge load | All 23 edge specs run concurrently, bounded by the batch pool | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L454-545 |

**Admin `OUser` seeding.** OrientDB 3.x's binary-protocol `CREATE DATABASE` populates `ORole` but leaves `OUser` empty, so a subsequent session that authenticates as a database user would fail with `InvalidCredentials`. On a fresh database `aconnect` seeds the admin row over REST before opening the session; on an existing database it opens directly and, only if that trips on `InvalidCredentials` / `AuthError`, falls back to a one-shot REST seed and retries ([`aioorient/client.py`](../../src/graphonauts/adapters/orientdb/aioorient/client.py) L103-140).

## Schema / DDL step

Schema DDL runs in `_acreate_schema` ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L352-396). It first pins the database's JSON datetime format as a standalone `ALTER DATABASE DATETIMEFORMAT "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"` command, then submits everything else as one `ascript` (OrientDB runs script statements in declared order, so `ALTER CLASS ... CLUSTERSELECTION` safely follows the `CREATE CLASS` lines):

- **8 vertex classes** `EXTENDS V`: `Person`, `Forum`, `Post`, `Comment`, `Tag`, `TagClass`, `Place`, `Organisation` ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L45-55).
- **23 edge classes** `EXTENDS E`, one per LDBC canonical relationship name: `KNOWS`, `LIKES_POST`, `LIKES_COMMENT`, `HAS_INTEREST`, `STUDY_AT`, `WORK_AT`, `PERSON_IS_LOCATED_IN`, `POST_IS_LOCATED_IN`, `COMMENT_IS_LOCATED_IN`, `ORGANISATION_IS_LOCATED_IN`, `HAS_MODERATOR`, `HAS_MEMBER`, `CONTAINER_OF`, `FORUM_HAS_TAG`, `POST_HAS_TAG`, `COMMENT_HAS_TAG`, `POST_HAS_CREATOR`, `COMMENT_HAS_CREATOR`, `REPLY_OF_POST`, `REPLY_OF_COMMENT`, `PLACE_IS_PART_OF`, `HAS_TYPE`, `IS_SUBCLASS_OF` ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L57-81).
- **Primary keys**: `CREATE PROPERTY X.id LONG` + `CREATE INDEX X.id UNIQUE_HASH_INDEX` on every vertex class ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L109-119; [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L386-388).
- **Secondary indices** and **multi-valued properties**: declared here, not deferred (see [Index strategy](#index-strategy) and [Preprocessing](#preprocessing)).
- **Cluster selection**: `ALTER CLASS X CLUSTERSELECTION 'round-robin'` on every vertex *and* edge class ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L394-395; [`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L184-197).

**Flat edge schema -- why one class per relationship.** An earlier design consolidated the five multi-cardinality LDBC names (`LIKES`, `IS_LOCATED_IN`, `HAS_TAG`, `HAS_CREATOR`, `REPLY_OF`) onto shared classes and split them in verify with `out.@class` / `in.@class` filters. Two problems forced the move to per-canonical classes ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L82-107): the endpoint filters dereferenced both vertex records per edge (≈5M random record loads for `COMMENT_HAS_TAG`'s 2.7M edges), whereas per-canonical classes make every verify a plain `SELECT count(*) FROM <class>`; and shared classes serialised all writes for a name onto one class's RidBag SBTree pages, whereas distinct classes use distinct `out_<edge>` / `in_<edge>` adjacency properties so concurrent writers touch disjoint pages. This flat shape also matches how Neo4j, ArangoDB, Memgraph, and Dgraph model these edges.

**Cluster selection rationale.** OrientDB auto-creates one cluster per CPU core per class, but the default cluster strategy always writes to the first cluster; round-robin spreads each successive insert to the next cluster so the parallel writers stop contending on a single cluster's page locks ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L26-35, L184-197).

## Preprocessing

Per-column coercion happens in the CSV specs' `transform` callables and the edge-property `dtype` handling; see [inconsistencies](../inconsistencies.md) for the data-model quirks these address.

| Concern | Handling | Source |
|---|---|---|
| Datetimes | ISO-8601 `+0000` strings -> aware `datetime` (`normalise_rfc3339_offset` + `datetime.fromisoformat`) -> native `DATETIME` | [`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L49-57 |
| Dates | `Person.birthday` ISO date -> `date` -> native `DATE`; empty string -> `None` (LDBC birthday is nullable) | [`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L60-62, L165-177 |
| Multi-valued `email` / `language` | semicolon-split into `list[str]` (`_split_or_empty`), encoded into `EMBEDDEDLIST STRING` by the typed-parameter path | [`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L65-72, L165-177 |
| Reserved words | `Comment` class back-quoted in every SQL statement via `_q()`, because `COMMENT` is an OrientDB SQL keyword | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L112-119; [`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L251-260 |
| Duplicate / dotted headers | header line skipped; positional column mapping is the source of truth | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L122-143 |
| Empty optional FKs | rows with an empty `dst_id_col` skipped for `optional` specs (the `replyOf` split; the root Place/TagClass self-references) | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L207-208; [`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L403-408 |
| Empty `length` | `Post.length` / `Comment.length` empty string -> `0` | [`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L184-205 |
| Edge property dtypes | `long` (`classYear`, `workFrom`) via `int()`; `datetime` (`creationDate`, `joinDate`) via the datetime parser; `string` as-is | [`csv_specs.py`](../../src/graphonauts/adapters/orientdb/_shared/csv_specs.py) L346-361; [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L214-221 |

**`DATETIMEFORMAT` pinning.** OrientDB's out-of-the-box datetime format is `yyyy-MM-dd HH:mm:ss` -- no timezone, second precision -- so a stored millisecond instant would serialise lossily over the HTTP/JSON transport (`…15:32:10.447Z` -> `…15:32:10`). The loader pins `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'` once, at load time, via `ALTER DATABASE DATETIMEFORMAT`. Only the REST client renders `DATETIME` through this format; the binary drivers decode the native wire value directly and ignore it ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L200-213; [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L375-382).

## Batching, parallelism, tuning

**Vertex phase.** Eight `asyncio.gather` tasks -- one per vertex class -- share the default eight-connection `aioorient` query pool. Each task streams its CSV in `CHUNK_VERTICES` chunks, issues one multi-row INSERT per chunk, and writes its own `_rid_maps` entry (collision-free, since each task owns a distinct class key) ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L402-448).

**Edge phase.** All 23 edge specs (13 within-CSV + 10 junction) run concurrently via `asyncio.gather`, bounded by the batch pool size of 8; specs 9--23 wait on the pool semaphore ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L454-484). Each spec streams its source CSV in `CHUNK_EDGES` chunks and ships each chunk as one `BEGIN; ...; COMMIT RETRY 100;` script ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L488-521).

> Note: the `load.py` module docstring's fourth pillar describes edges as loading "sequential by chunk," but the implemented `_aload_edges_parallel` runs every spec concurrently ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L454-484); the concurrent behavior is what the code does.

Concurrent edge writes across classes are safe because: (a) each LDBC canonical lives on its own edge class, so two writers touch disjoint `out_<edge>` / `in_<edge>` adjacency properties even when endpoints share a vertex; (b) the SBTreeBonsai forcing flag means adding an edge does not rewrite the endpoint vertex record, so the vertex's MVCC version never bumps on edge insertion; and (c) `COMMIT RETRY 100` absorbs the residual SBTree-page contention within a class cheaply on the server side ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L454-480).

| Knob | Value | Source | Rationale |
|---|---|---|---|
| `CHUNK_VERTICES` | 1000 | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L90 | Rows per multi-row INSERT; SQL text ≈30-50 KB, params ≈10k entries -- under wire limits, amortises fixed round-trip cost |
| `CHUNK_EDGES` | 5000 | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L100 | Edges per `BEGIN…COMMIT RETRY 100` script; flat schema keeps each transaction on one class's SBTree pages so the contention window stays narrow; drop to 2000 if `COMMIT RETRY` storms on a hot hub |
| query pool size | 8 (aioorient default) | [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L46-47 | Saturated by the 8 concurrent vertex tasks |
| `batch_pool_size` | 8 (bumped from default 2) | [`aioorient/client.py`](../../src/graphonauts/adapters/orientdb/aioorient/client.py) L89-101 | Bounds edge concurrency; independent of the query pool so verify and client-adapter queries never starve |
| `-Xms4G -Xmx12G` | JVM heap | [`docker/orientdb.compose.yml`](../../docker/orientdb.compose.yml) L31 | Comment-scale working set fits; 12G max leaves headroom in the 16G container |
| `-DridBag.embeddedToSbtreeBonsaiThreshold=-1` | force SBTreeBonsai | [`docker/orientdb.compose.yml`](../../docker/orientdb.compose.yml) L31 | Default RidBag storage embeds the adjacency list in the vertex record, so each edge insert rewrites the vertex and bumps its MVCC version; with many edges per hub and parallel writers this cascades into `OConcurrentModificationException`. Threshold `-1` pushes every RidBag into external SBTree storage, so the vertex record is not rewritten and the only conflict surface is the SBTree page -- resolved cheaply by `COMMIT RETRY 100`. This is the lever that makes edge parallelism safe |

## Index strategy

- **Primary key** -- `UNIQUE_HASH_INDEX` on every vertex `id LONG`, declared upfront in the schema DDL phase ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L109-119). The bulk loader does not itself probe these (the in-memory RID maps serve that role); the hash index exists for verify point lookups, for the client adapters that filter by `id`, and as a uniqueness guard. Hash indexes answer point lookups in O(1) but cannot serve range or `ORDER BY` predicates.
- **Secondary indices** -- declared in the same DDL block, not deferred. Each is a `CREATE PROPERTY` + `CREATE INDEX ... NOTUNIQUE` (OrientDB's SB-tree variant, which supports equality *and* range scans without enforcing uniqueness) ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L389-391; [`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L121-165):

  | Class.property | Type | Index | Serves |
  |---|---|---|---|
  | `Person.creationDate` | `DATETIME` | `NOTUNIQUE` | range scan / sort / birth-cohort catalog queries |
  | `Person.email` | `EMBEDDEDLIST STRING` | `NOTUNIQUE` | prefix lookup (the SB-tree expands the embedded list, one entry per element) |
  | `Post.creationDate` | `DATETIME` | `NOTUNIQUE` | creationDate sort / bounded join filter |
  | `Comment.creationDate` | `DATETIME` | `NOTUNIQUE` | creationDate-bounded comment filters |
  | `Place.name` | `STRING` | `NOTUNIQUE` | country lookup by exact name |

  These keep OrientDB symmetric with the maximalist engines (Neo4j, Memgraph, ArangoDB) so cross-engine query comparisons measure the algorithmic difference rather than scan-vs-index. `Person.email` carries both its property declaration and index here so the two travel together; `Person.language` is declared as a plain `EMBEDDEDLIST STRING` property (no index) in `EMBEDDED_LIST_PROPERTIES` ([`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L167-182).

## Caveats and limitations

- **Re-runs require a clean database volume.** OrientDB persists `databases/graphonauts/` in a named volume; re-running the loader against a populated database would fail the `UNIQUE_HASH_INDEX` on the duplicate-id INSERTs. The clean cadence is `docker compose -f docker/orientdb.compose.yml down -v && up -d` before `graphonauts load orientdb`. (Design implied by the upfront unique index on `id`, [`schema.py`](../../src/graphonauts/adapters/orientdb/_shared/schema.py) L109-119; the loader has an `aclear()` that drops all classes, [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L317-322.)
- **RID-map memory.** The vertex phase holds an `id -> RID` dict per class for the duration of the edge phase; the Comment map at ~2M entries dominates, roughly 200 MB across all eight classes at SF1 (loader's own estimate, [`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L283-287). This trades client memory for the elimination of per-edge server index probes.
- **Structurally slower than document-edge engines.** `CREATE EDGE` maintains bidirectional adjacency (an `out_<class>` SBTree on the source and an `in_<class>` SBTree on the destination per edge). The bulk loader's design reduces contention but cannot remove this per-edge structural cost.
- **Bootstrap side effects.** Database creation and admin-user seeding are folded into `aconnect`; they are idempotent, but a fresh database always incurs one REST round trip to seed `OUser` ([`aioorient/client.py`](../../src/graphonauts/adapters/orientdb/aioorient/client.py) L103-140).
- **`aioorient` is a published PyPI dependency.** The driver is the project author's own async binary-protocol client, published to PyPI and declared as an ordinary versioned requirement (`aioorient>=1.0` in `pyproject.toml`, no path pin). All four OrientDB clients ship and are registered: the `aioorient` binary client (the default), the `pyorientdb` (sync) client, the `aiohttp_rest` REST client, and the `aioorient_ogm` OGM client ([`__init__.py`](../../src/graphonauts/adapters/orientdb/__init__.py) L71-92).

### Reference load figures

The loader records per-entity wall-clock into `_per_entity_seconds`, surfaced into `LoadResult.per_entity_seconds` in the saved `load.json` ([`load.py`](../../src/graphonauts/adapters/orientdb/load.py) L288-293, L515-521). A reference SF1 run produced 33/33 verify passes (8 vertex + 2 multi-valued Person counts + 23 edge counts) with a total load wall time of ≈1,471 s and peak server memory ≈11.3 GB. Treat these as indicative of one machine, not a portable benchmark; measurement methodology lives in [server-time](../measurement/server-time.md) and [server-memory](../measurement/server-memory.md).
