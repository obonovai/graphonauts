# Neo4j loading

Neo4j ingests the LDBC SNB SF1 dataset with Cypher `LOAD CSV`, reading the
bind-mounted published archive directly with no preprocessing. Each vertex and
each edge type is a separate Cypher statement wrapped in
`CALL (row) { ... } IN TRANSACTIONS OF 5000 ROWS` for periodic-commit batching.
Unique constraints on every vertex `id` are created before ingest (edge wiring
depends on them); non-unique secondary indices are created after. Dates and
timestamps are parsed straight into Neo4j's native `Date` / `DateTime` types.
The loader lives in `src/graphonauts/adapters/neo4j/load.py`.

## Scope

This document owns the Neo4j load path only. For adjacent topics see:

- [dataset](../dataset.md) -- LDBC SNB schema, entity/edge counts, CSV archive layout.
- [inconsistencies](../inconsistencies.md) -- data-model quirks (dotted headers, duplicated headers, multi-valued columns, foreign-key merging).
- [loading overview](overview.md) -- cross-database comparison of load strategies.
- [temporal](../temporal.md) -- how each engine represents dates/timestamps.
- [server-time](../measurement/server-time.md), [server-memory](../measurement/server-memory.md) -- load-time measurement mechanics.

## Engine and image

| Property | Value | Source |
| --- | --- | --- |
| Image | `neo4j:5.26.6-community` | `docker/neo4j.compose.yml:3` |
| Container | `neo4j-graphonaut` | `docker/neo4j.compose.yml:4` |
| HTTP port (browser) | `7474` | `docker/neo4j.compose.yml:6` |
| Bolt port (driver) | `7687` | `docker/neo4j.compose.yml:7` |
| Plugins | APOC | `docker/neo4j.compose.yml:21` |
| Driver | official `neo4j` Python driver, async client `neo4j_async` | `src/graphonauts/adapters/neo4j/__init__.py:55-70` |

The SF1 archive is bind-mounted read-only at `/var/lib/snb/raw`
(`docker/neo4j.compose.yml:18`). It is mounted **outside** `/var/lib/neo4j/`
deliberately: the Neo4j entrypoint recursively `chown`s everything under
`/var/lib/neo4j/` at startup, which fails on a read-only bind mount
(`docker/neo4j.compose.yml:12-18`). `NEO4J_server_directories_import` points
`LOAD CSV` at that same location (`docker/neo4j.compose.yml:27`).

## CSV archive variant

Neo4j loads the `CsvCompositeMergeForeign-StringDateFormatter` variant
(`src/graphonauts/adapters/neo4j/__init__.py:40`).

- **Composite-merged foreign keys**: single-cardinality outgoing edges are
  merged into the vertex CSV as foreign-key columns, so re-reading the same
  vertex file with `MATCH … MATCH … CREATE` produces those edges without a
  dedicated edge file. Multi-valued person properties (`email`, `language`)
  are also merged inline as semicolon-joined columns rather than in separate
  files (`src/graphonauts/adapters/neo4j/load.py:36-42`).
- **String date formatter**: timestamps ship as ISO-8601 strings and
  birthdays as `YYYY-MM-DD`. `LOAD CSV` reads everything as strings; the
  loader parses them directly into native Neo4j temporals with no numeric
  conversion (`src/graphonauts/adapters/neo4j/__init__.py:40-53`).

The dataset directory resolved inside the container is
`/var/lib/snb/raw/sf1/social_network-sf1-<variant>/{static,dynamic}/` -- the
read-only bind mount that `NEO4J_server_directories_import` points `LOAD CSV`
at (`docker/neo4j.compose.yml:18,27`) -- addressed by the
`file:///sf1/social_network-sf1-<variant>/<relpath>` URIs built in `_file_uri`
(`src/graphonauts/adapters/neo4j/load.py:74-85`). (The `load.py` module
docstring still names the stock `/var/lib/neo4j/import` path; the compose file
overrides it.)

## Load mechanism

The loader uses Cypher `LOAD CSV`, **not** `neo4j-admin database import`
(`src/graphonauts/adapters/neo4j/load.py:1-14`). The rationale recorded in the
loader module: `neo4j-admin import` requires vertex CSVs carrying only own
properties plus separate edge CSVs annotated with `:START_ID` / `:END_ID` /
`:TYPE`. The published LDBC variants embed foreign keys inside vertex CSVs, so
using `neo4j-admin import` would require either preprocessing the archives into
split vertex/edge files or regenerating custom CSVs from LDBC Datagen -- both
non-trivial. `LOAD CSV` runs against the published archive directly. Switching
to `neo4j-admin import` is noted as a possible follow-up at higher scale
factors (`src/graphonauts/adapters/neo4j/load.py:3-14`).

The load sequence in `Neo4jLoader.aload` is
(`src/graphonauts/adapters/neo4j/load.py:504-530`):

1. Verify the host dataset directory exists, else abort with a download hint
   (`src/graphonauts/adapters/neo4j/load.py:542-550`).
2. Clear the database (`CLEAR_STATEMENT`).
3. Create pre-load unique constraints.
4. Run each `VERTEX_STEPS` statement in order.
5. Run each `EDGE_STEPS` statement in order.
6. Create post-load secondary indices.

Each statement runs in its own session via `session.run`
(`src/graphonauts/adapters/neo4j/load.py::_arun`). There are 8 vertex steps
(`VERTEX_STEPS`) and 20 edge steps (`EDGE_STEPS`)
(`src/graphonauts/adapters/neo4j/load.py:94-210`, `226-494`).

### Vertex steps

Vertices use `LOAD CSV WITH HEADERS … FIELDTERMINATOR '|'`, so columns are
accessed by name (`row.id`, `row.firstName`, `row.creationDate`, …). `id`
columns are cast with `toInteger`; `length` on Post/Comment likewise
(`src/graphonauts/adapters/neo4j/load.py:94-210`).

### Edge steps

Edges come from two shapes
(`src/graphonauts/adapters/neo4j/load.py:213-224`):

- **Merged FK columns inside vertex files** (e.g. `Place.isPartOf`,
  `Tag.hasType`, `Person.place`, `Post.creator`/`Forum.id`/`place`,
  `Comment.replyOfPost`/`replyOfComment`). These re-read the vertex CSV
  `WITH HEADERS`, filter empty FK rows with
  `WHERE row.<fk> IS NOT NULL AND row.<fk> <> ''`, then
  `MATCH … MATCH … CREATE` the relationship
  (`src/graphonauts/adapters/neo4j/load.py:228-362`).
- **Dedicated edge files** (`KNOWS`, `LIKES`, `HAS_INTEREST`, `STUDY_AT`,
  `WORK_AT`, `HAS_MEMBER`, `*_HAS_TAG`). These load **without** headers and use
  positional access `row[0]`, `row[1]`, `row[2]`, skipping the header row with
  `WHERE row[0] <> '<known header>'`
  (`src/graphonauts/adapters/neo4j/load.py:364-493`).

Some steps create several relationships from one file: the `post_0_0.csv` edge
step emits `HAS_CREATOR`, `CONTAINER_OF`, and `IS_LOCATED_IN` in a single
`CALL` block (`src/graphonauts/adapters/neo4j/load.py:307-322`).

## Schema / DDL step

DDL is declared in `src/graphonauts/adapters/neo4j/_shared/schema.py` and
applied by the loader, not per query -- indices are treated as part of the
loaded dataset (`src/graphonauts/adapters/neo4j/_shared/schema.py:1-12`).

- `PRE_LOAD_CONSTRAINTS` -- `CREATE CONSTRAINT … REQUIRE n.id IS UNIQUE` for
  all 8 labels (Person, Forum, Post, Comment, Tag, TagClass, Place,
  Organisation) (`src/graphonauts/adapters/neo4j/_shared/schema.py:23-32`).
  Each uses `IF NOT EXISTS`, so re-runs are safe.
- `POST_LOAD_INDICES` -- non-unique indices on selected non-id properties
  (`src/graphonauts/adapters/neo4j/_shared/schema.py:36-49`); see
  [Index strategy](#index-strategy).
- `CLEAR_STATEMENT` -- `MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS
  OF 10000 ROWS`, run first for idempotency
  (`src/graphonauts/adapters/neo4j/_shared/schema.py::CLEAR_STATEMENT`).

## Preprocessing

`LOAD CSV` reads the published archive as-is; the "preprocessing" is entirely
inline Cypher expressions. See [inconsistencies](../inconsistencies.md) for
the underlying data-model quirks.

| Concern | Handling | Source |
| --- | --- | --- |
| Timestamps | `datetime(row.creationDate)` -> native `DateTime` | `src/graphonauts/adapters/neo4j/load.py:154,171,185,203` |
| Birthday (calendar date) | `date(row.birthday)` -> native `Date` | `src/graphonauts/adapters/neo4j/load.py:153` |
| Integer years (`classYear`, `workFrom`) | `toInteger(row[2])`, kept as `Long` | `src/graphonauts/adapters/neo4j/load.py:425,438` |
| Multi-valued `email` / `language` | `CASE WHEN … IS NULL OR = '' THEN [] ELSE split(row.x, ';') END` -> Cypher list | `src/graphonauts/adapters/neo4j/load.py:156-157` |
| Dotted header `Forum.id` in `post_0_0.csv` | bracket subscript `row["Forum.id"]` (Cypher reads a bracketed backtick as a variable, not a quoted key) | `src/graphonauts/adapters/neo4j/load.py:26-28,315` |
| Duplicated `Person.id` header in `person_knows_person_0_0.csv` | edge files loaded **headerless** with positional access to avoid `WITH HEADERS` collapsing duplicate keys | `src/graphonauts/adapters/neo4j/load.py:30-34,364-376` |
| Header row in headerless edge files | skipped with `WHERE row[0] <> '<known header>'` | `src/graphonauts/adapters/neo4j/load.py:369,382,447,473,486` |
| Empty merged FK columns | filtered with `WHERE row.<fk> IS NOT NULL AND row.<fk> <> ''` | `src/graphonauts/adapters/neo4j/load.py:233,246,259,272` |

Note the native-temporal choice is Neo4j-specific: the loader stores real
`DateTime`/`Date` so idiomatic `datetime('…')` / `date('…')` predicates match,
which is what SQL->Cypher translation naturally produces
(`src/graphonauts/adapters/neo4j/__init__.py:40-53`). See
[temporal](../temporal.md) for the cross-engine comparison.

## Batching, parallelism, tuning

- **Batching.** Every vertex and edge statement wraps its write in
  `CALL (row) { … } IN TRANSACTIONS OF 5000 ROWS`
  (`CHUNK_ROWS = 5000`, `src/graphonauts/adapters/neo4j/load.py:62`). This is
  Neo4j 5.x periodic-commit batching: each 5000-row chunk commits as its own
  transaction, keeping heap use bounded across the multi-million-row edge
  files.
- **Parallelism.** Steps run sequentially -- vertices before edges, one
  statement per session (`src/graphonauts/adapters/neo4j/load.py:516-530`).
  No inter-step concurrency; ordering guarantees the `MATCH` targets for edge
  wiring already exist.
- **Container tuning** (`docker/neo4j.compose.yml:22-31`):

  | Setting | Value |
  | --- | --- |
  | `server.memory.heap.initial_size` | `2G` |
  | `server.memory.heap.max_size` | `4G` |
  | `server.memory.pagecache.size` | `2G` |
  | `db.transaction.timeout` | `1800s` |
  | `server.config.strict_validation.enabled` | `false` |
  | `dbms.security.allow_csv_import_from_file_urls` | `true` |

## Index strategy

Indices are split into two phases for an engine-forced reason recorded in
`src/graphonauts/adapters/neo4j/_shared/schema.py:5-18`:

- **Pre-load unique constraints** on every vertex `id`. Each implicitly
  creates a unique index. Edge wiring uses `MATCH (n:Label {id: row.x})`
  lookups; without the index that would be a full label scan per row, making
  the load O(N²). The constraints therefore run before ingest
  (`src/graphonauts/adapters/neo4j/_shared/schema.py:8-11,23-32`).
- **Post-load secondary indices** on selected non-id properties, built over
  fully-loaded data (`src/graphonauts/adapters/neo4j/_shared/schema.py:36-49`):

  | Label | Property | Index name |
  | --- | --- | --- |
  | Person | `creationDate` | `person_creation_date` |
  | Person | `email` | `person_email` |
  | Post | `creationDate` | `post_creation_date` |
  | Comment | `creationDate` | `comment_creation_date` |
  | Forum | `title` | `forum_title` |
  | Tag | `name` | `tag_name` |
  | TagClass | `name` | `tagclass_name` |
  | Place | `name` | `place_name` |
  | Organisation | `name` | `organisation_name` |

Some Person properties (`firstName`, `lastName`, `locationIP`, `browserUsed`)
are deliberately left unindexed so indexed-vs-non-indexed query variants can
target the same label without altering the index environment
(`src/graphonauts/adapters/neo4j/_shared/schema.py:14-18`).

## Caveats and limitations

- **Single-shard file names only.** `VERTEX_STEPS` / `EDGE_STEPS` reference
  fixed `_0_0.csv` file names. An archive sharded as `_0_1` / `_1_0` would
  require globbing each shard (`src/graphonauts/adapters/neo4j/load.py:94-494`).
- **Sequential, not the fastest possible native path.** `LOAD CSV` is chosen
  for zero preprocessing over the archive shape, not for peak load throughput;
  `neo4j-admin import` remains a documented follow-up
  (`src/graphonauts/adapters/neo4j/load.py:3-14`).
- **`file:///` URI semantics.** Neo4j 5.x resolves the `file:///` path relative
  to `server.directories.import`, stripping the leading `/`; an
  absolute-looking path would be rejected. The loader builds relative URIs
  accordingly (`src/graphonauts/adapters/neo4j/load.py:74-85`).
- **Idempotency.** The load clears the database first and uses
  `IF NOT EXISTS` on constraints, so re-runs are safe but destructive to any
  existing data (`src/graphonauts/adapters/neo4j/load.py:552-554`,
  `src/graphonauts/adapters/neo4j/_shared/schema.py::CLEAR_STATEMENT`).
</content>
</invoke>
