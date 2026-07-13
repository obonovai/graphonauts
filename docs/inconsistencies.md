# The divergence catalogue

The eight engines in this benchmark store and query the same LDBC SNB dataset,
but each does so in its own idiom: some have a native temporal type and some do
not, some have a list-valued property type and some do not, some model edge
properties as first-class attributes and some attach them out-of-band, and each
handles reserved-word collisions, absent identifiers, and empty text differently.
For a latency benchmark those choices are just the engine being itself. For the
*correctness* axis -- checking that two engines answered a query with the *same
data* -- they are noise that must be neutralised, or every comparison would report
false mismatches. This document is the exhaustive catalogue of those
representational divergences and of the single mechanism that folds each one away
for equivalence checking.

## Scope

This doc owns the divergence catalogue: datetime storage, multi-valued/list
properties, edge-property storage, ID handling, null/empty handling,
reserved-word renames, and query-layer support gaps. Adjacent topics live in
sibling docs and are linked rather than restated:

- The temporal contract in full -- the two-layer "store idiomatically, fold to
  epoch-ms" model, per-representation fold rules, and the round-trip test -- is
  [temporal.md](temporal.md). This doc covers datetime only as one divergence
  among several and defers the mechanics there.
- The schema, cardinalities, property types, and archive variants are
  [dataset.md](dataset.md).
- Per-engine loading detail is under [loading/](loading/overview.md) (one file
  per engine: [postgres](loading/postgres.md), [neo4j](loading/neo4j.md),
  [memgraph](loading/memgraph.md), [arangodb](loading/arangodb.md),
  [orientdb](loading/orientdb.md), [nebulagraph](loading/nebulagraph.md),
  [dgraph](loading/dgraph.md), [gremlin](loading/gremlin.md)).

## The neutralising mechanism

Two functions absorb every divergence in this catalogue.

The **cross-DB fold** lives in `src/graphonauts/base/compare.py`. Its
`canonical_cell` (`compare.py:96`) rewrites one result cell onto a canonical,
comparable form; `normalize_rows` applies it to every cell of every row
(`compare.py:134`), and `compare_results` judges the two normalised sets for
equality (`compare.py:166`). Two properties of that comparison do most of the
neutralising work:

- **Temporal unification.** `datetime`/`date` objects, engine temporal objects
  (via a `to_native` duck-type), and ISO-8601 strings all fold to integer
  epoch-milliseconds UTC (`compare.py:107`--`131`); integral numbers fold to
  `int`. So a Postgres `datetime`, a Neo4j `.epochMillis` integer, and an
  ArangoDB ISO string denoting the same instant compare equal
  (`compare.py:16`--`25`). ISO detection is guarded by a strict regex
  (`compare.py:44`) so free-text columns are never mistaken for a timestamp.
- **Order-insensitivity.** `data_match` is multiset equality
  (`compare.py:210`), so queries without a defined `ORDER BY` do not report
  false mismatches from engine-arbitrary row order; a separate `order_match`
  is reported for the queries where order is meaningful (`compare.py:211`).

The **load-side helpers** live in `src/graphonauts/base/temporal.py`:
`normalise_rfc3339_offset` rewrites the archive's `+0000` offset to strict
`+00:00` (`temporal.py:25`), and `iso_to_epoch_ms` is the independent
ground-truth reference for the round-trip test (`temporal.py:40`). Details in
[temporal.md](temporal.md).

Everything below is a divergence that one of these two mechanisms -- or a
per-adapter load transform or query rewrite feeding into them -- makes invisible
to the equivalence check.

## Datetime storage

The dataset's temporal columns arrive as LDBC `StringDateFormatter` ISO-8601
strings with an RFC-822-style `+0000` offset (`2010-02-14T15:32:10.447+0000`)
and plain calendar dates (`1989-12-03`), both denoting UTC
(`temporal.py:11`--`16`). How each engine stores them diverges sharply.

| Engine | Native temporal type? | Stored as | Key source |
|--------|-----------------------|-----------|------------|
| Postgres | Yes | `TIMESTAMP WITH TIME ZONE` / `DATE`, `COPY`-parsed | `postgres/_shared/schema.py:77`, `:76` |
| Neo4j | Yes | `DateTime` / `Date` via `datetime(...)` / `date(...)` | `neo4j/load.py:185` |
| Memgraph | Yes | native `DateTime` / `Date`, `+0000` parsed as UTC | `memgraph/load.py:40`--`44` |
| OrientDB | Yes | `DATETIME` / `DATE`, ms precision | `orientdb/_shared/csv_specs.py:49`--`57` |
| NebulaGraph | Yes (naive) | `DATETIME` / `DATE`, offset stripped at load | `nebulagraph/_shared/schema.py:36`--`42` |
| Dgraph | Yes | `datetime` predicate, `xs:dateTime` literal | `dgraph/_shared/schema.py:156`, `dgraph/load.py:147` |
| ArangoDB | **No** | ISO-8601 string, `+0000` -> `Z` | `arangodb/load.py:275`--`289` |
| Gremlin / TinkerGraph | **No** | ISO-8601 string, `+0000` -> `Z` | `gremlin/_shared/schema.py:11`--`18`, `:41`--`44` |

The two engines with **no native datetime type** -- ArangoDB and
Gremlin/TinkerGraph -- store an ISO string instead. ArangoDB's `_iso_zulu`
rewrites the trailing `+0000` to `Z` because ArangoDB's own `DATE_TIMESTAMP`
returns `null` for the bare `+0000` offset (`arangodb/load.py:275`--`289`).
Gremlin's Groovy preamble does the byte-identical `+0000` -> `Z` rewrite
(`gremlin/_shared/schema.py:41`--`44`), and the schema comment notes the parity
is deliberate -- the archive's fixed-width `.sss` milliseconds keep `.000` for
whole seconds so lexical string order matches instant order
(`gremlin/_shared/schema.py:11`--`18`).

Three engines with a native type still need a load- or config-time nudge:

- **NebulaGraph** -- `DATETIME` is timezone-naive and rejects an offset suffix
  (`datetime("...+0000")` -> `BAD_DATA`, verified), and `nebula-importer` has no
  per-value transform. The loader therefore *stages* offset-stripped copies of
  the temporal-bearing CSVs before the importer runs
  (`nebulagraph/load.py:194`--`226`), a line-oriented `split("|")` / `join("|")`
  that touches only the datetime column index so free-text `content` with an
  incidental `+0000` is untouched (`nebulagraph/load.py:205`--`208`). All
  containers run `TZ=UTC` so the naive value is unambiguous
  (`nebulagraph/_shared/schema.py:36`--`42`).
- **OrientDB (REST transport only).** OrientDB's default JSON datetime format is
  `yyyy-MM-dd HH:mm:ss` -- no timezone, second precision -- so a stored
  millisecond instant serialises lossily over HTTP
  (`…15:32:10.447Z` -> `…15:32:10`), unrecoverable client-side
  (`orientdb/_shared/schema.py:200`--`213`). The loader pins
  `ALTER DATABASE DATETIMEFORMAT "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"` once at
  provisioning (`orientdb/_shared/schema.py:200`, `orientdb/load.py:374`--`382`).
  The binary drivers (`aioorient`, `pyorientdb`) decode the native wire value
  and ignore the setting (`orientdb/_shared/schema.py:206`--`208`).
- **Dgraph.** The `+0000` offset is normalised to `+00:00` on the way in
  because Dgraph's `xs:dateTime` literal rejects the colon-less form
  (`dgraph/load.py:144`--`147`, `temporal.py:25`--`33`).

**Fold.** Every one of these representations -- native `datetime`/`date`, engine
temporal objects, ISO strings -- folds to integer epoch-ms in `canonical_cell`
(`compare.py:107`--`131`), so the storage divergence is invisible to the
comparison. Full per-representation rules are in [temporal.md](temporal.md).

## Multi-valued / list properties

A `Person` has multiple `email` addresses and multiple spoken `language`s
(published as `speaks`). These are the only genuinely multi-valued vertex
properties. `Post.language` is single-valued (the post's content language) and
must not be confused with `Person.language`. Storage diverges by whether the
engine has a list-valued property type.

| Engine | `Person.email` / `speaks` stored as | Source |
|--------|-------------------------------------|--------|
| Neo4j | native list, `split(row.email, ';')` | `neo4j/load.py:156`--`157` |
| Memgraph | native list, `split(...)` | `memgraph/load.py:179`--`180` |
| ArangoDB | JSON array, `_split_or_empty` on `;` | `arangodb/load.py:395`--`396`, `:268` |
| OrientDB | `EMBEDDEDLIST STRING`, split on `;` | `orientdb/_shared/schema.py:167`--`169`, `csv_specs.py:65`--`72` |
| Gremlin | list-cardinality vertex property | `gremlin/load.py:139`--`140` |
| Dgraph | `[string]` predicate, **repeated triples** | `dgraph/_shared/schema.py:148`--`149`, `load.py:409`--`416` |
| Postgres | **junction tables** `person_email` / `person_speaks` | `postgres/_shared/schema.py:83`--`96` |
| NebulaGraph | **one joined semicolon string** (no list type) | `nebulagraph/_shared/schema.py:44`--`49` |

Three engines cannot represent the list as a single property value and diverge
structurally:

- **NebulaGraph has no usable list property type.** NebulaGraph 3.x has a `LIST`
  type but it cannot be a vertex property (only inside expressions and result
  rows), so the loader stores the semicolon-joined string *verbatim*
  (`nebulagraph/_shared/schema.py:44`--`49`). The `email` and `speaks` columns
  are declared plain `STRING` (`nebulagraph/_shared/schema.py:115`--`116`) and
  the importer maps them straight through -- `email` -> CSV column 10, `speaks`
  -> column 9 (`nebulagraph/_shared/importer_config.py:275`--`282`). Per-value
  semantics require a server-side `SPLIT`
  (`nebulagraph/_shared/schema.py:48`--`49`).
- **Dgraph uses repeated identical-predicate triples.** A `[string]` predicate
  is populated by emitting one N-Quad per element
  (`_emit_person_email` / `_emit_person_speaks`, `dgraph/load.py:409`--`416`),
  which is Dgraph's encoding for a multi-valued scalar
  (`dgraph/load.py:403`--`404`).
- **Postgres uses junction tables.** `person_email(person_id, email)` and
  `person_speaks(person_id, language)` are separate tables loaded from the
  MergeForeign archive's separate CSVs
  (`postgres/_shared/schema.py:83`--`96`, `postgres/load.py:70`--`71`).

**Fold.** `canonical_cell` recurses into list/tuple cells
(`compare.py:124`--`125`), so a native list column compares element-wise. Where
an engine's storage prevents returning a set-shaped column identically, the
divergence is reconciled in that engine's query text (e.g. Dgraph's `Q-S6`
projects `min` over the multi-valued `email` set to reproduce the representative
value all engines return; NebulaGraph's `Q-S6` `STARTS WITH` matches the first
email -- see each engine's `queries.py`), and the resulting scalar folds normally.

## Edge-property storage

Six edges carry a scalar payload: `creationDate` on `KNOWS` / `LIKES_POST` /
`LIKES_COMMENT`, `joinDate` on `HAS_MEMBER`, `classYear` on `STUDY_AT`, and
`workFrom` on `WORK_AT` (`dgraph/_shared/schema.py:30`--`31`). Engines with a
first-class edge object store these as an ordinary edge property; the two that
model edges differently diverge.

| Engine | Edge model | Edge property stored as | Source |
|--------|------------|-------------------------|--------|
| Neo4j / Memgraph / OrientDB / ArangoDB | first-class edge | edge property | `arangodb/load.py:585`, `orientdb/_shared/csv_specs.py:218`--`219` |
| NebulaGraph | typed edge | edge property (`DATETIME` / `INT64`) | `nebulagraph/_shared/schema.py:167`--`174` |
| Postgres | junction / FK row | column on the edge table | `postgres/_shared/schema.py:99`--`104` |
| Dgraph | uid predicate (no edge object) | **facet** on the uid predicate | `dgraph/_shared/schema.py:30`--`41` |

**Dgraph has no first-class edges** -- everything is a predicate on a node -- so
the six attributed edges carry their scalar as a Dgraph *facet* on the uid
predicate (`_facet_datetime` / `_facet_int`, `dgraph/load.py:150`--`173`;
`_uid_triple` appends the facet clause, `:176`--`185`). Facets are emitted
**unquoted** so Dgraph's parser auto-types them: a bare RFC-3339 value becomes a
`DATETIME` facet, a bare integer becomes an `INT` facet; a quoted value would
be mis-stored as a `STRING` (`dgraph/load.py:150`--`173`). Facets are
**schemaless** (no `schema.txt` entry) and **not indexable**, but no other
engine indexes these edge properties either, so parity holds
(`dgraph/_shared/schema.py:37`--`39`). This keeps Dgraph's edge cardinalities
identical to every other engine while preserving the payloads.

**Fold.** An edge-property value read back from any engine is an integer,
`datetime`, or ISO string and folds through `canonical_cell` like any other
cell; the queries that read facets (`Q-G2` / `Q-G7`) verify equal, including the
reverse `~has_member` path.

## ID handling

Every entity carries an LDBC integer id, globally unique per entity type but
*not* across types. Engines diverge on whether that id is the storage key, a
scalar property, or must be namespaced.

| Engine | LDBC id is… | Notes | Source |
|--------|-------------|-------|--------|
| Postgres | `BIGINT PRIMARY KEY` | native | `postgres/_shared/schema.py:38` |
| Neo4j | property `id` + `UNIQUE` constraint | constraint index used by edge-ingest `MATCH` | `neo4j/_shared/schema.py:23`--`32` |
| Memgraph | property `id` + explicit index | no uniqueness constraint (see below) | `memgraph/_shared/schema.py:28`--`37` |
| ArangoDB | `_key` (string) + `id` (int) | edges use composed `_id` (`"Person/933"`), no `MATCH` | `arangodb/load.py:358`--`359`, `arangodb/_shared/schema.py:21`--`26` |
| OrientDB | `id LONG` + `UNIQUE_HASH_INDEX` | loader resolves edges via in-memory id->RID map | `orientdb/_shared/schema.py:109`--`119` |
| Dgraph | `ldbc_id: int @index(int)` scalar | internal identity is the blank-node subject / uid | `dgraph/_shared/schema.py:112`, `dgraph/load.py:113`--`122` |
| Gremlin | `id` **property** (`as Long`), **no index** | see below | `gremlin/load.py:135`, `gremlin/_shared/schema.py:26`--`33` |
| NebulaGraph | **prefixed into the VID** (`person_<id>`) | single VID namespace, see below | `nebulagraph/_shared/schema.py:27`--`33`, `:72`--`81` |

Two engines diverge in ways that matter for both loading and querying:

- **NebulaGraph prefixes the id into a single VID namespace.** VIDs live in one
  namespace across every tag in a space, and LDBC integer ids are not unique
  across entity types, so the loader prefixes them per entity type
  (`person_<id>`, `comment_<id>`, …) via the importer's `concatItems`
  (`nebulagraph/_shared/schema.py:27`--`33`, `:72`--`81`). The id therefore lives
  *only* in the VID; queries recover it with `id($$)` and strip the prefix
  (`nebulagraph/nebula3_sync/queries.py:15`, `_vid_to_int`).
- **Gremlin stores the id as a `Long` property and deliberately does not index
  it.** `graph.createIndex('id', Vertex.class)` is intentionally *not* used:
  TinkerGraph's index is a type-strict HashMap keyed on `Long`, but
  Gremlin-Groovy integer literals take the smallest fitting type, so
  `has('Person','id',933)` sends an `Integer` and an index lookup would silently
  return nothing, while the scan path compares numbers type-agnostically
  (`gremlin/_shared/schema.py:26`--`33`). Correctness beats speed; label scans
  over the in-memory SF1 graph are fast enough.

**Fold.** Genuine integer ids pass straight through `canonical_cell`
(`compare.py:115`--`116`), and the module's docstring notes there is no ambiguity
-- nothing that is a plain integer on one side arrives as a timestamp on the
other (`compare.py:22`--`25`). Prefixed VIDs and internal uids never reach the
comparison because queries project the recovered LDBC id.

## Null / empty-text handling

The LDBC image-only posts carry an empty `content`. Neo4j's `LOAD CSV` yields
`null` for an absent field, but other engines yield an empty string `""`;
uncorrected, `""` would read as a mismatch against Neo4j's `null`
(`memgraph/load.py:50`--`56`). Similarly, empty `language` / `email` become an
empty list rather than a null on the list-native engines.

| Engine | Empty `content` reconciled | Where | Source |
|--------|----------------------------|-------|--------|
| Neo4j | (reference) `null` from `LOAD CSV` | -- | `memgraph/load.py:51` |
| Memgraph | `'' -> NULL` **at load** | loader | `memgraph/load.py:209`, `:224` |
| ArangoDB | `"" -> null` **at query time** (stored verbatim) | query | `arangodb/python_arango_async/queries.py:36`--`39`, `:72` |
| OrientDB | `'' -> NULL` in-query | query | `orientdb/aiohttp_rest/queries.py:48` |
| Dgraph | empty string emits **no triple** (predicate absent) | loader | `dgraph/load.py:132`--`135` |
| Neo4j/Memgraph `email`/`language` | empty -> `[]` | loader | `neo4j/load.py:156`--`157`, `memgraph/load.py:179`--`180` |

The load-time vs query-time split is real and worth flagging for anyone reading
a captured result set: Memgraph coalesces `'' -> NULL` *at load*
(`memgraph/load.py:209`, `:224`), matching the Person `language`/`email` `-> []`
coalescing it already applies (`memgraph/load.py:56`), whereas ArangoDB stores
`content` verbatim as `""` and coalesces `"" -> null` *in each content-bearing
projection* (`arangodb/python_arango_async/queries.py:36`--`39`). Dgraph's `_str_triple` simply
emits no triple for an empty value, so the predicate is absent
(`dgraph/load.py:132`--`135`). Neo4j/Memgraph store `email`/`language` as an
empty list `[]` when the source column is empty
(`neo4j/load.py:156`--`157`, `memgraph/load.py:179`--`180`).

**Fold.** `canonical_cell` returns `None` and `str`/list values unchanged
(`compare.py:117`, `:124`), so once each engine's `content` reads as `null`, the
cells compare equal. This is a correctness reconciliation the comparison layer
does *not* do on its own -- it is applied per-adapter at load or query time.

## Reserved-word renames

Some LDBC label and property names collide with an engine's reserved words or
identifier rules and must be renamed or escaped. A rename changes the stored
name; the queries and verify statements for that engine use the renamed form.

| Engine | Collision | Handling | Source |
|--------|-----------|----------|--------|
| OrientDB | `Comment` vertex class (`COMMENT` is SQL keyword) | back-quoted in DDL / verify / INSERT | `orientdb/_shared/schema.py:37`--`40`, `:251`--`260`, `orientdb/load.py:113`--`119` |
| NebulaGraph | `type` (Place/Org discriminator) | **renamed** `placeType` / `organisationType` | `nebulagraph/_shared/schema.py:51`--`54`, `:150`--`156` |
| NebulaGraph | `Tag` (`TAG` reserved), `Comment` (mixed-case auto-lowercased) | back-quoted to preserve case | `nebulagraph/_shared/schema.py:131`--`147` |
| Dgraph | `type` predicate (global namespace) | **renamed** `type_label` | `dgraph/_shared/schema.py:142`, `nebulagraph/_shared/schema.py:52`--`54` |
| Dgraph | `Person.language` vs `Post.language` collision | **renamed** `speaks` / `post_language` | `dgraph/_shared/schema.py:8`--`18` |

Dgraph's renames are driven by a distinct cause: **predicates are global, not
per-type** (`dgraph/_shared/schema.py:8`), so two identically-named LDBC fields
collide unless one is renamed. `Person.language` (multi-valued) becomes
`speaks: [string]`, `Person.email` becomes `email: [string]`, and
`Post.language` (single-valued) becomes `post_language: string`
(`dgraph/_shared/schema.py:13`--`18`). NebulaGraph's `type` rename is to avoid
backticking every reference, and it explicitly notes the parity with Dgraph's
`type_label` (`nebulagraph/_shared/schema.py:51`--`54`).

**Fold.** Renames are transparent to the comparison because each engine's query
projects the catalogue's column names; the fold operates on values, not on
stored property names.

## Query-layer support gaps

A few catalogue queries are not expressible, or not runnable, on a given engine.
These are confirmed in the adapter query modules (the id is simply absent from
that engine's `QUERIES` dict). They are genuine engine limitations, not defects, and are
excluded from that engine's pass count rather than compared.

| Query | Engine | Gap | Source |
|-------|--------|-----|--------|
| Q-S4 (non-indexed prefix scan) | Dgraph | ➖ unsupported -- needs a trigram index | absent from `dgraph/pydgraph_async/queries.py` `QUERIES` |
| Q-M2 (non-indexed sort) | Dgraph | ➖ unsupported -- refuses non-indexed `ORDER BY` | absent from the Dgraph `QUERIES` dict |
| Q-G3 (shortest path) | Postgres | ⏱️ recursive CTE times out (>120 s) | `postgres/asyncpg/queries.py:264`--`285` |

Two other query-layer divergences are worth noting because they change *how* a
query is expressed, not *whether* it runs:

- **Dgraph `Q-S2` runs client-side.** Dgraph requires an index for `eq` even
  inside a `@filter`, and `firstName` is deliberately unindexed, so `Q-S2`'s
  non-indexed point lookup is a full scan filtered client-side
  (`dgraph/pydgraph_async/queries.py:63`).
  It is present and verifies equal. NebulaGraph's `Q-S2` and `Q-S4` likewise run
  via a sentinel-enumeration fallback (the distributed engine lacks a bare-tag
  scan) and both verify equal against the reference (checked with
  `graphonauts compare`). NebulaGraph does *not* drop these queries.
- **NebulaGraph splits fan-out-heavy pipelines.** graphd's pipe buffer overflows
  on a single mega-pipeline at SF1, so `Q-G2` / `Q-G6` / `Q-A5` / `Q-A6` /
  `Q-A7` / `Q-T3` are split into small nGQL stages joined and aggregated
  client-side (`nebulagraph/nebula3_sync/queries.py:561`--`562`). The results are
  identical; only the execution shape differs.

**Transport limit (not a semantic gap).** Dgraph's gRPC client raises the
inbound message cap from the 4 MiB default to 256 MiB
(`dgraph/pydgraph_async/client.py:32`--`41`), because whole-result-set captures
for `Q-A5` / `Q-G2` / `Q-G6` (68k--90k rows) overran the default with
`RESOURCE_EXHAUSTED`. This affects
what can be transported, not what the query returns.

## Tie-break nondeterminism (recorded, not folded)

`Q-M2` (`ORDER BY firstName LIMIT 10`) cuts through a large block of persons tied
on `firstName` (`"A."`); each engine returns a different valid top-10, marked `≈`
on memgraph, arangodb, orientdb, and nebulagraph. This is genuine tie-break
nondeterminism at a `LIMIT` boundary, not a representational divergence, and it
is *not* folded away -- the multiset comparison correctly reports the difference,
and it is recorded as an expected finding on a non-indexed-sort performance
probe. `order_match` (`compare.py:211`) is the signal that surfaces it.
