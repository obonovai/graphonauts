# Loading -- Memgraph

Memgraph ingests the LDBC SNB SF1 dataset with server-side Cypher `LOAD CSV`
driven by `USING PERIODIC COMMIT n`. The engine reads the CSV files directly
from a read-only bind mount, so row data never crosses Bolt; the driver only
submits the `LOAD CSV` statements. The adapter reuses the same composite-merged
archive and the same overall shape as the [Neo4j loader](neo4j.md) -- both speak
Bolt through the official `neo4j` async driver -- but it diverges in `LOAD CSV`
syntax, chunking directive, index DDL (no uniqueness constraints), and a few
data-normalisation steps. This document describes only how Memgraph loads SF1.

**Scope.** For the SF1 graph schema (labels, edge types, cardinalities) see
[dataset](../dataset.md). For temporal typing across engines see
[temporal](../temporal.md). For the data-model quirks this loader works around
(dotted headers, duplicate headers, empty-string vs null, multi-valued person
properties) see [inconsistencies](../inconsistencies.md); they are summarised
briefly below and covered in depth there. For how Memgraph compares to the other
loaders see the [loading overview](overview.md).

## Engine, image, and ports

Source: `docker/memgraph.compose.yml`.

| Property | Value | Source |
| --- | --- | --- |
| Image | `memgraph/memgraph:3.11.0` | `docker/memgraph.compose.yml:3` |
| Container name | `memgraph-graphonaut` | `docker/memgraph.compose.yml:4` |
| Bolt port | host `7688` -> container `7687` | `docker/memgraph.compose.yml:16` |
| Memory limit | 16 GB | `docker/memgraph.compose.yml:25-28` |
| Data bind mount | `../data/raw` -> `/var/lib/snb/raw:ro` | `docker/memgraph.compose.yml:24` |

The host port `7688` is chosen so the Memgraph container can coexist with Neo4j
on `7687` (`docker/memgraph.compose.yml:16`). The client connects to
`bolt://localhost:7688` with `auth=None`, because Memgraph has no default
authentication (`neo4j_async/client.py:24-33`).

The compose command disables durability churn: automatic snapshots on exit
(`--storage-snapshot-on-exit=false`), the periodic snapshot interval
(`--storage-snapshot-interval-sec=0`), and the write-ahead log
(`--storage-wal-enabled=false`) are all turned off
(`docker/memgraph.compose.yml:5-14`). The loader instead issues a single
`CREATE SNAPSHOT` at the end (see [Caveats](#caveats-and-limitations)).

The SF1 archive is bind-mounted read-only *outside* `/var/lib/memgraph` so the
entrypoint's startup `chown` sweep does not trip on the read-only mount -- the
same pattern the Neo4j adapter uses (`docker/memgraph.compose.yml:21-24`,
`adapters/memgraph/__init__.py:35-42`).

## CSV archive variant

`CSV_VARIANT = "CsvCompositeMergeForeign-StringDateFormatter"`
(`adapters/memgraph/__init__.py:44`) -- the same archive the Neo4j adapter consumes.

- *Composite-merged foreign keys*: each vertex CSV carries its merged FK columns
  (e.g. `place.isPartOf`, `person.place`, `post.creator`), so edge steps can
  re-`LOAD` a vertex file and create its 1-cardinality edges from those columns
  rather than needing a dedicated edge file (`load.py:237-339`).
- *StringDateFormatter*: timestamps arrive as ISO-8601 strings with an explicit
  `+0000` offset, parsed into native temporal types at load time (see
  [Preprocessing](#preprocessing)).
- The variant merges multi-valued person properties (`email`, `language`) into
  `person_0_0.csv` as semicolon-separated columns (`adapters/memgraph/__init__.py:44-52`).

The loader expects the archive extracted on the host at
`data/raw/sf1/social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/`,
which it resolves via `DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"`
(`load.py:497`). Container-side paths are built as
`/var/lib/snb/raw/sf1/social_network-sf1-<variant>/<relpath>`
(`load.py:89-91`, `adapters/memgraph/__init__.py:35`). Memgraph's `LOAD CSV` takes a plain
absolute container path -- no `file:///` URL and no import-dir-relative
resolution as in Neo4j (`adapters/memgraph/__init__.py:36-42`). If the directory is missing the
loader raises a `FileNotFoundError` with download instructions before touching
the database (`load.py:543-550`).

## Load mechanism

The loader is `MemgraphLoader.aload` (`load.py:499-531`). It runs entirely
server-side: each step is one Cypher statement of the form

```
USING PERIODIC COMMIT 5000
LOAD CSV FROM '<abs path>' WITH HEADER DELIMITER "|" AS row
CREATE (...) / MATCH (...) CREATE (...)
```

submitted over Bolt (`load.py:121-489`, `load.py:574-576`). Because
`LOAD CSV` reads the file from the bind mount, per-row data does not cross the
socket; `USING PERIODIC COMMIT n` chunks the transaction every `n` rows without
buffering the whole file (`load.py:1-9`). This is the Memgraph equivalent of
Neo4j's `LOAD CSV ... CALL { ... } IN TRANSACTIONS OF n ROWS` pattern. The
load.py header records that an earlier client-side `UNWIND $rows` implementation
took roughly 3× longer because every row was Bolt-serialised over the socket
(`load.py:6-9`); the current server-side approach avoids that.

Memgraph's `LOAD CSV` syntax differs from Neo4j's in three ways the loader
relies on (`load.py:11-23`):

| Aspect | Neo4j 5.x | Memgraph 3.11 |
| --- | --- | --- |
| Header keyword | `WITH HEADERS` (plural) | `WITH HEADER` (singular) |
| Delimiter | trailing `FIELDTERMINATOR` | `DELIMITER "\|"` in the clause |
| Row scope | `CALL (row) { ... }` scope-passing | flows from `... AS row` into later clauses |
| Chunking | `CALL { ... } IN TRANSACTIONS OF n ROWS` | `USING PERIODIC COMMIT n` (legacy directive) |

The loader uses `USING PERIODIC COMMIT n` rather than
`CALL { ... } IN TRANSACTIONS`; both are supported, but the directive is simpler
to read and needs no `WITH row` inside a subquery body (`load.py:20-23`).

### Driver

The client is `MemgraphClient` (`neo4j_async/client.py:18-80`), the official
`neo4j` async driver (Bolt). It is registered as the `neo4j_async` client and is
the default (`adapters/memgraph/__init__.py:54-69`). A dedicated `pymgclient` and `gqlalchemy`
client are registered in the client map but their modules are separate; the load
path uses `neo4j_async` (`adapters/memgraph/__init__.py:54-58`).

### Step order

`aload` executes in a fixed order (`load.py:499-531`):

1. `_verify_dataset_present` -- fail fast if the archive is absent.
2. Clear the database (`MATCH (n) DETACH DELETE n`, `schema.py:56`).
3. Create pre-load indices (`load.py:556-559`).
4. Load all 8 vertex steps, `FREE MEMORY` after each (`load.py:511-516`).
5. Load all 20 edge steps (`EDGE_STEPS`), `FREE MEMORY` after each (`load.py:518-523`).
6. Create secondary (post-load) indices (`load.py:561-564`).
7. `CREATE SNAPSHOT` (`load.py:570-572`).

Vertex steps cover Place, TagClass, Tag, Organisation, Person, Forum, Post, and
Comment (`load.py:121-229`). Edge steps are a mix of two shapes
(`load.py:237-489`):

- **Merged-FK passes** re-`LOAD` a vertex CSV, filter the FK column with
  `WITH row WHERE row.<fk> IS NOT NULL AND row.<fk> <> ''`, `MATCH` both
  endpoints by id, and `CREATE` the edge (e.g. `IS_PART_OF`, `HAS_TYPE`,
  `PERSON_IS_LOCATED_IN`, `HAS_MODERATOR`) (`load.py:239-311`). The `post` and
  `comment` files create three and two edges respectively in a single pass
  (`HAS_CREATOR`, `CONTAINER_OF`, `IS_LOCATED_IN`) (`load.py:312-339`).
- **Dedicated edge files** (`person_knows_person`, `person_likes_*`,
  `person_hasInterest_tag`, `person_studyAt/workAt_organisation`,
  `forum_hasMember_person`, `*_hasTag_tag`) are loaded `NO HEADER` with
  positional `row[0]`/`row[1]`/`row[2]` access (`load.py:369-488`).

## Schema and DDL

Index DDL lives in `_shared/schema.py`. Memgraph uses **no uniqueness
constraints** (`schema.py:5-14`). The schema module documents the reasoning: in
Neo4j 5.x a uniqueness constraint implicitly creates a lookup index, but in
Memgraph a constraint enforces uniqueness *without* creating a label-property
index for fast lookup, and adds per-insert check overhead. An earlier attempt
with constraints (dated 2026-05-07 in the source) hung after 5,000 rows of
HAS_TYPE, diagnosed as full-label scans during edge ingest combined with
constraint-maintenance churn (`schema.py:7-14`). Because LDBC SNB SF1 ids are
globally unique and the verify step catches accidental duplication, the loader
relies on explicit indices only (`schema.py:16-22`).

Clearing uses a single `MATCH (n) DETACH DELETE n` (`schema.py:56`); the source
notes Memgraph does not support Neo4j's `CALL { ... } IN TRANSACTIONS` chunking
form for the delete, but that a single `DETACH DELETE` is fine at SF1
(`schema.py:53-56`).

## Preprocessing

The loader applies several normalisations at ingest to match the cross-engine
reference (Postgres / Neo4j). These quirks are owned by
[inconsistencies](../inconsistencies.md); the mechanics as implemented here:

- **Temporal typing.** `_dt(expr)` emits `datetime(expr)` and `_date(expr)`
  emits `date(expr)` (`load.py:94-114`). The StringDateFormatter CSVs carry
  `creationDate` / `joinDate` / `birthday` as ISO-8601 strings; these parse
  straight into native `DateTime` / `Date` values, so no epoch construction or
  offset rewriting is needed (`load.py:39-48`, `load.py:94-104`). `classYear`
  (`STUDY_AT`) and `workFrom` (`WORK_AT`) stay integers via `toInteger`, because
  they are calendar years, not instants (`load.py:426`, `load.py:438`,
  `load.py:47-48`). The source notes this was verified against Memgraph 3.11
  parsing the archive's `+0000` offset directly (`load.py:98-101`). See
  [temporal](../temporal.md).
- **Multi-valued person properties.** `language` and `email` are split from
  their semicolon-separated columns into Cypher lists via
  `CASE WHEN row.<col> IS NULL OR row.<col> = '' THEN [] ELSE split(row.<col>, ';') END`
  (`load.py:179-180`).
- **Empty text -> NULL.** Memgraph's `LOAD CSV` yields an empty string `""` for
  an absent field where Neo4j yields `null`; the LDBC image-only posts carry an
  empty `content`. The loader coalesces `'' -> NULL` for `Post.content` and
  `Comment.content` so they match Neo4j's `null` in the cross-engine equivalence
  check (`load.py:52-56`, `load.py:209`, `load.py:224`).
- **Dotted header.** `post_0_0.csv` has a column literally named `Forum.id`;
  the `row.<name>` accessor cannot parse the dot, so it is read with the string
  subscript `row["Forum.id"]` (`load.py:26-29`, `load.py:320`).
- **Duplicate headers / reserved header rows.** `person_knows_person_0_0.csv`
  ships duplicate `Person.id` headers, which `WITH HEADER` would silently
  collapse. That file -- and, for consistency, every dedicated edge file -- is
  loaded `NO HEADER`, with the literal header row skipped by a positional guard
  `WITH row WHERE row[0] <> '<header literal>'` (e.g. `'Person.id'`,
  `'Forum.id'`, `'Post.id'`, `'Comment.id'`) and columns accessed by index
  (`load.py:30-33`, `load.py:364-488`).
- **`replyOf` split.** Cypher disallows `MATCH` inside `FOREACH`, so
  `comment.replyOf` is loaded as two separate passes, `REPLY_OF_POST` and
  `REPLY_OF_COMMENT`, each re-`LOAD`ing `comment_0_0.csv` with a `WHERE` filter
  on `replyOfPost` / `replyOfComment` (`load.py:35-37`, `load.py:340-363`).

## Batching, parallelism, and tuning knobs

| Knob | Value | Source |
| --- | --- | --- |
| Chunk size (`USING PERIODIC COMMIT`) | `CHUNK_ROWS = 5000` rows | `load.py:77`, `load.py:126` |
| Parallelism | none -- steps run sequentially in one session loop | `load.py:511-523` |
| Per-step memory reclaim | `FREE MEMORY` after every vertex and edge step | `load.py:566-568`, `load.py:516`, `load.py:522` |
| Container memory limit | 16 GB | `docker/memgraph.compose.yml:25-28` |

`CHUNK_ROWS` (5,000) is interpolated into every step's
`USING PERIODIC COMMIT {CHUNK_ROWS}` (`load.py:77`, `load.py:126` and each step
thereafter). Steps run one at a time; there is no concurrency across steps
(`load.py:511-523`). `FREE MEMORY` runs between every step to reclaim buffers
accumulated by the in-memory storage engine so cumulative ingest does not
exhaust RAM (`load.py:60-63`, `load.py:566-568`).

## Index strategy

Indices are a load-time concern, split into two phases (`load.py:58-60`,
`schema.py:25-51`):

**Pre-load** -- explicit label-property indices on every vertex's primary key
(`schema.py:28-37`), created before any data so edge-ingest
`MATCH (n:Label {id: x})` lookups are O(1) probes rather than O(N) label scans:

```
CREATE INDEX ON :Person(id)      CREATE INDEX ON :Tag(id)
CREATE INDEX ON :Forum(id)       CREATE INDEX ON :TagClass(id)
CREATE INDEX ON :Post(id)        CREATE INDEX ON :Place(id)
CREATE INDEX ON :Comment(id)     CREATE INDEX ON :Organisation(id)
```

**Post-load** -- secondary indices created after data ingest, covering the
read-side queries (`schema.py:39-51`):

```
CREATE INDEX ON :Person(creationDate)   CREATE INDEX ON :Forum(title)
CREATE INDEX ON :Person(email)          CREATE INDEX ON :Tag(name)
CREATE INDEX ON :Post(creationDate)     CREATE INDEX ON :TagClass(name)
CREATE INDEX ON :Comment(creationDate)  CREATE INDEX ON :Place(name)
                                        CREATE INDEX ON :Organisation(name)
```

Both index sets use Memgraph's `CREATE INDEX ON :Label(prop)` form, not Neo4j's
constraint-backed indices (`schema.py:8-14`).

## Caveats and limitations

- **No uniqueness enforcement at the storage layer.** Duplicate ids would not be
  rejected by the database; correctness relies on LDBC ids being globally unique
  plus the separate verify step's row-count checks (`schema.py:16-22`).
- **Sequential, single-session load.** No cross-step parallelism
  (`load.py:511-523`).
- **Sharding assumption.** Every step names a specific `_0_0` file
  (`load.py:121-489`); an archive sharded differently (`_0_1`, `_1_0`) would
  require globbing each shard, as in the Neo4j adapter.
- **Snapshot persistence.** Automatic snapshots and the WAL are disabled in
  compose (`docker/memgraph.compose.yml:5-14`); a single post-load
  `CREATE SNAPSHOT` (`load.py:570-572`) is what makes the loaded graph survive
  container restarts. If that statement did not run, the in-memory graph would
  be lost on restart.
- **Idempotency.** Re-running clears the database first with
  `MATCH (n) DETACH DELETE n` (`load.py:552-554`, `schema.py:56`).

### Reference: observed load

Load time and peak resident memory are captured per run under
`results/load/memgraph/<timestamp>/` (`load.json` + `memory.png`). The
authoritative timing/memory methodology lives under
[measurement](../measurement/server-time.md).
