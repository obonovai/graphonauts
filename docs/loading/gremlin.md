# Gremlin (TinkerPop) loading

## Summary

The Gremlin adapter loads LDBC SNB SF1 into an **in-memory TinkerGraph** behind
**Gremlin Server 3.8.1**. It does not ship rows over the wire: each load step
submits one self-contained Gremlin-Groovy script that runs in the server JVM,
reads a bind-mounted CSV file, and mutates the embedded graph directly -- the
same "let the engine read the file" shape as Neo4j's `LOAD CSV`. Vertex labels
are PascalCase and edge labels are unified SCREAMING_SNAKE, matching the Neo4j
model. The load is idempotent (`graph.clear()` first) and, because TinkerGraph
is on-heap only, volatile across container restarts. This adapter is **load-only**:
there is no `verify` (the count sweep OOM-kills the graph) and no `benchmark`
(no `queries.py`).

**Scope.** This doc owns how Gremlin loads SF1. For the source schema, entity
cardinalities, and archive layout see [dataset](../dataset.md). For the
data-model quirks touched here (multi-valued properties, NULL-as-absent, date
string encoding, id collisions) see [inconsistencies](../inconsistencies.md)
and [temporal](../temporal.md). For how loading is orchestrated and measured
across engines see [loading overview](overview.md) and
[measurement/server-time](../measurement/server-time.md). Query translation is
out of scope for this adapter -- see [queries](../queries.md).

## Engine and image

| Property | Value | Source |
| --- | --- | --- |
| Image | `tinkerpop/gremlin-server:3.8.1` | `docker/gremlin.compose.yml:3` |
| Storage | Embedded in-memory TinkerGraph (volatile) | `docker/gremlin/conf/gremlin-server.yaml:17-18`, `tinkergraph-empty.properties` |
| Port | `8182:8182` (WebSocket `ws://localhost:8182/gremlin`) | `docker/gremlin.compose.yml:12-13` |
| TraversalSource | `g`, bound over the empty graph at startup | `docker/gremlin/conf/graphonauts-init.groovy:10-11` |
| Heap | `JAVA_OPTIONS: -Xms2g -Xmx20g` | `docker/gremlin.compose.yml:20` |
| Container name | `gremlin-graphonaut` | `docker/gremlin.compose.yml:4` |

The whole SF1 graph (~3.2M vertices + ~17.3M edges) lives on the JVM heap, so
the heap must cover the full dataset; the compose file notes that Neo4j and
ArangoDB containers should be stopped so the Docker VM has room
(`docker/gremlin.compose.yml:16-20`). No named volumes are declared: the graph
is volatile by design and a container restart empties it, requiring a reload
(`docker/gremlin.compose.yml:26-28`).

TinkerGraph is chosen over JanusGraph because it needs no schema or index
administration and label scans over an in-memory SF1 graph are fast enough for
the eval workload; JanusGraph would add a storage backend, mandatory
schema/composite-index management, and a much longer bulk load
(consistent with the no-schema/no-index mechanism below;
`src/graphonauts/adapters/gremlin/_shared/schema.py`).

### Container specifics

The stock image entrypoint runs `sed -i` to rewrite the `host:` line of the
config to the container's IP, which fails on a read-only conf bind mount. The
compose file therefore bypasses the entrypoint and runs
`bin/gremlin-server.sh` directly against
`conf-graphonauts/gremlin-server.yaml`, with `host: 0.0.0.0` baked into the
config (`docker/gremlin.compose.yml:5-11`,
`docker/gremlin/conf/gremlin-server.yaml:1-13`). All metrics reporters are
disabled so the readiness line (`Channel started at port 8182`) stays in the
`docker logs` tail that the health check polls
(`docker/gremlin/conf/gremlin-server.yaml:32-36`; health indicator in
`src/graphonauts/adapters/gremlin/__init__.py:43-46`).

## CSV archive variant

`CsvCompositeMergeForeign-StringDateFormatter`
(`src/graphonauts/adapters/gremlin/__init__.py:57`). This is the composite
ISO-8601 archive shared with the other composite-layout engines (Neo4j,
Memgraph, ArangoDB, OrientDB, NebulaGraph), so one download serves them all
(`src/graphonauts/adapters/gremlin/__init__.py:58-66`). Its consequences for
the load:

- **Composite**: multi-valued `email` and `language` are semicolon-joined
  columns inside `person_0_0.csv`, split and stored as list-cardinality vertex
  properties (`adapters/gremlin/load.py:139-140`).
- **MergeForeign**: 1-N foreign keys are embedded in the vertex CSVs and become
  edges on a second pass over the same file (`adapters/gremlin/load.py:180-287`).
- **StringDateFormatter**: date columns are ISO-8601 strings; the `+0000`
  offset is rewritten to a `Z` suffix on ingest (see Preprocessing).

The dataset directory inside the container is
`/var/lib/snb/raw/sf1/social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter`
(`adapters/gremlin/__init__.py:55`, `adapters/gremlin/_shared/schema.py:38`);
on the host it is `data/raw/sf1/...`, bind-mounted read-only at
`/var/lib/snb/raw` (`docker/gremlin.compose.yml:25`).

## Load mechanism: server-side Groovy scripts

`gremlinpython` has no bulk-import tool, and shipping ~20M `addV`/`addE` calls
over the WebSocket takes hours. Instead `graphonauts load gremlin` submits one
self-contained Gremlin-Groovy script per CSV file; the script runs inside the
server JVM, reads the bind-mounted CSV, and mutates the embedded TinkerGraph
directly (`adapters/gremlin/load.py:1-9`,
`adapters/gremlin/_shared/schema.py:1-7`).

Each script iterates the file with `File.eachLine('UTF-8')`, skips the header
row, and splits each data row on the pipe delimiter with `line.split('\\|', -1)`
-- the pipe is a regex metacharacter (hence the escape), and the `-1` limit keeps
trailing empty fields such as the comment row's empty `replyOfComment` column
(`adapters/gremlin/load.py:60-73`). Every step returns a per-entity count map
keyed by the canonical `EXPECTED_COUNTS_SF1` names
(`adapters/gremlin/load.py:78-95`); the loader prints these and soft-warns on
mismatch (`adapters/gremlin/load.py:388-391, 423-427`).

The load runs in two phases over `[*VERTEX_STEPS, *EDGE_STEPS]`
(`adapters/gremlin/load.py:383`):

1. **Vertex steps** (`adapters/gremlin/load.py:105-177`): one `graph.addVertex`
   per row for the 8 labels -- Place, TagClass, Tag, Organisation, Person, Forum,
   Post, Comment. The LDBC `id` is written as a vertex **property** cast to
   `Long` (`'id', f[0] as Long`), not as the element id (see Caveats).
2. **Edge steps** (`adapters/gremlin/load.py:231-363`), in two shapes mirroring
   the Neo4j loader:
   - **Merged FKs** re-read a vertex CSV and turn each FK column into an edge
     (e.g. `place.isPartOf`, `organisation.place`, `person.place`,
     `forum.moderator`). Post and Comment bundle all their FK edges into one
     file pass each (`_POST_FK_SCRIPT` at `load.py:190-207`, `_COMMENT_FK_SCRIPT`
     at `load.py:209-229`).
   - **Dedicated edge files** for M-N relationships (`knows`, `likes`,
     `hasInterest`, `studyAt`, `workAt`, forum/post/comment `hasTag`, forum
     `hasMember`).

### Edge wiring across sessionless requests

Gremlin Server sessionless requests share no bindings, so an edge script cannot
reuse a lookup map built by an earlier request. Every edge script therefore
rebuilds the `id -> vertex` HashMaps it needs with one full `graph.vertices()`
sweep, dispatching on `v.label()`, then resolves both endpoints with O(1) map
gets per row (`adapters/gremlin/_shared/schema.py:20-24, 75-84`;
`adapters/gremlin/load.py:10-15`). The maps are pre-sized so SF1 cardinalities
stay under the 0.75 HashMap load factor
(`adapters/gremlin/_shared/schema.py:55-67`). This full sweep is still orders of
magnitude cheaper than per-row `g.V().has(...)` traversals for ~17M edges
(`adapters/gremlin/_shared/schema.py:22-24`).

## Schema / DDL step

There is **no DDL and no schema declaration**. TinkerGraph is schemaless: labels
and property keys come into existence as vertices and edges are added. The only
pre-load step is `graph.clear()`, which drops all elements before the load
begins (`CLEAR_SCRIPT` in `adapters/gremlin/_shared/schema.py:46-49`, invoked at
`adapters/gremlin/load.py:379-381`). Before that, the loader checks the dataset
directory exists on the host (`adapters/gremlin/load.py:404-411`) and probes
that the server can read the mount from inside the container
(`MOUNT_PROBE_SCRIPT`, `adapters/gremlin/_shared/schema.py:51-53`;
`adapters/gremlin/load.py:413-421`).

The label/edge/property contract the load produces matches the Neo4j adapter's
property-graph schema (`adapters/gremlin/__init__.py:9-25`):

- 8 PascalCase vertex labels: Person, Forum, Post, Comment, Place, Organisation,
  Tag, TagClass.
- 15 unified SCREAMING_SNAKE edge labels: KNOWS, HAS_CREATOR, HAS_TAG,
  IS_LOCATED_IN, HAS_MEMBER, HAS_INTEREST, LIKES, REPLY_OF, CONTAINER_OF,
  IS_PART_OF, HAS_MODERATOR, HAS_TYPE, IS_SUBCLASS_OF, STUDY_AT, WORK_AT -- the
  same set as Neo4j's relationship types (edge-emitting calls in
  `adapters/gremlin/load.py:200-361`).
- camelCase property names.

## Preprocessing

See [inconsistencies](../inconsistencies.md) and [temporal](../temporal.md) for
the cross-engine rationale; the Gremlin-specific handling is:

- **Dates as ISO-8601 strings.** TinkerPop has no portable date constructor, so
  dates are stored as strings. The source columns carry an RFC-822-style
  `+0000` UTC offset (e.g. `2010-02-14T15:32:10.447+0000`); on ingest the
  `iso` closure rewrites the trailing `+0000` to `Z`, yielding
  `2010-02-14T15:32:10.447Z` (`adapters/gremlin/_shared/schema.py:9-18, 41-44`).
  `birthday` is a plain UTC calendar date (`1989-12-03`) stored verbatim via the
  `isoD` closure (`_shared/schema.py:43`). The archive's fixed-width `.sss`
  milliseconds keep `.000` on whole seconds, so string comparison orders
  lexically exactly like instant comparison, and the output is byte-identical to
  the ArangoDB store (`_shared/schema.py:9-18`). Edges carry the same string
  dates where present (`creationDate` on KNOWS/LIKES, `joinDate` on HAS_MEMBER --
  `load.py:294, 302, 310, 339`).
- **Multi-valued properties.** `language` and `email` are semicolon-joined in
  `person_0_0.csv`; each is split on `;` and stored with
  `VertexProperty.Cardinality.list` (`adapters/gremlin/load.py:139-140`).
- **NULL as absent property.** Optional text columns are guarded (`if (f[i])`)
  so a Postgres NULL becomes an *absent* property rather than an empty string --
  e.g. Post `imageFile`/`language`/`content`, Comment `content`
  (`adapters/gremlin/load.py:159-161, 173`). This is the same convention as the
  Neo4j load and makes `.hasNot('col')` the correct `IS NULL` translation
  (`adapters/gremlin/load.py:98-103`).
- **Guarded FK edges.** Merged-FK edge steps skip rows whose FK column is empty
  via a `guard` index; reply edges are similarly conditional
  (`adapters/gremlin/load.py:82-95, 222-223`).
- **Numeric casts.** `length`, `classYear`, and `workFrom` are cast `as Integer`
  (`adapters/gremlin/load.py:158, 171, 325, 332`).
- **Headers / delimiter / quoting.** Header is skipped by row number, pipe is the
  delimiter, and the CSVs contain no quoting or escape
  characters (`adapters/gremlin/load.py:60-73`).

## Batching, parallelism, and tuning knobs

| Knob | Value | Source |
| --- | --- | --- |
| Unit of work | One Groovy script per CSV file (whole-file, single request) | `adapters/gremlin/load.py:51-95, 383-391` |
| Parallelism | None -- steps run sequentially over one WebSocket | `adapters/gremlin/load.py:383-391` |
| Per-request timeout | `LOAD_TIMEOUT_MS = 1_800_000` (30 min), passed on each submit | `adapters/gremlin/load.py:48, 380, 387` |
| Server `evaluationTimeout` | Raised from stock 30 s to 30 min (`1800000` ms) | `docker/gremlin/conf/gremlin-server.yaml:6-7, 15` |
| Heap | `-Xms2g -Xmx20g` | `docker/gremlin.compose.yml:20` |
| Map pre-sizing | Per-label HashMap capacities under 0.75 load factor | `adapters/gremlin/_shared/schema.py:55-67` |

There is no row-level batching or commit sizing: each file is one transaction's
worth of in-memory mutations, and the 30-minute timeout covers the largest step
(`comment_0_0.csv`, ~2M rows -> ~5.1M edges -- `adapters/gremlin/load.py:45-48`).

## Index strategy: none (deliberate)

`graph.createIndex('id', Vertex.class)` is intentionally **not** used
(`adapters/gremlin/_shared/schema.py:26-33`). TinkerGraph's index is a
type-strict HashMap: `id` values are stored as `Long` (LDBC ids exceed int
range), but Gremlin-Groovy integer literals take the smallest fitting type, so a
query like `has('Person','id',933)` sends an `Integer`. An index lookup would
silently return nothing, whereas the scan path compares numbers type-agnostically
via `NumberHelper`. For an eval measuring result correctness a silent
wrong-results index is the worst failure mode, so the load relies on full label
scans, which are fast enough over an in-memory SF1 graph
(`adapters/gremlin/_shared/schema.py:26-33`).

> Note: comments in `adapters/gremlin/__init__.py:23-25` and
> `docker/gremlin/conf/graphonauts-init.groovy:5-8` mention an `id` index; these
> are stale. The authoritative load path (`_shared/schema.py:26-33`, and the
> absence of any `createIndex` call in `load.py`) creates no index.

## Caveats and limitations

- **Load-only adapter.** The adapter supports `load` only. `verify` is
  intentionally unsupported: its count sweep (33 count traversals over the full
  SF1 graph) pushes the JVM heap past `-Xmx20g` and OOM-kills the container, so
  the per-step creation counts returned by each load script **are** the load gate
  (`adapters/gremlin/load.py:22-26, 388-391`;
  `adapters/gremlin/__init__.py:29-31`). `benchmark` is out of scope -- there is
  no `queries.py` for this adapter (`adapters/gremlin/__init__.py:29-31`).
- **Volatile storage.** TinkerGraph is in-memory; a container restart empties the
  graph and requires re-running `graphonauts load gremlin`
  (`adapters/gremlin/load.py:17-20`; `docker/gremlin.compose.yml:26-28`).
- **Idempotent.** `aload()` always starts from `graph.clear()`, so re-running
  rebuilds the graph from scratch (`adapters/gremlin/load.py:17-20, 379-381`).
- **`id` collisions.** LDBC ids collide across labels (Person 933 and Post 933
  coexist), so `id` is a property queried as `g.V().has('Label','id',933)`, never
  the element id `g.V(933)` (`adapters/gremlin/__init__.py:22-25`;
  `load.py` writes `'id', f[0] as Long` per vertex). See
  [inconsistencies](../inconsistencies.md).
- **Sequential, single-connection load.** No parallelism; the wall-clock time is
  the sum of per-step times recorded in `_per_entity_seconds`
  (`adapters/gremlin/load.py:383-391`). See
  [measurement/server-time](../measurement/server-time.md).

## Runbook

```bash
docker stop neo4j-graphonaut arangodb-graphonaut   # free Docker VM memory
docker compose -f docker/gremlin.compose.yml up -d
uv run graphonauts load gremlin                    # ~minutes; per-step counts are the load gate
                                                   # verify is unsupported (it OOM-kills the container)
```
