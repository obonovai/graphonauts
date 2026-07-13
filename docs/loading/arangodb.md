# Loading ArangoDB

## Summary

ArangoDB loads the LDBC SNB SF1 dataset with the native `arangoimport` CLI,
invoked once per target collection via `docker exec -i` and fed JSON Lines on
stdin -- no intermediate JSONL files are written to disk. Each LDBC vertex label
becomes a **document collection** and each relationship type becomes its own
**edge collection**; a metadata-only named graph ties them together after
ingest. ArangoDB has no native date type, so temporal values are stored as
ISO-8601 strings and multi-valued person properties become JSON arrays. The
schema (collections, secondary indices, named graph) is created and dropped
through the `python-arango-async` client -- `arangoimport` is only the
bulk-write tool, not the orchestration layer.

**Scope.** This document covers how ArangoDB ingests SF1. For the dataset
layout, file inventory, and expected counts see [dataset](../dataset.md); for
the cross-database loading comparison see [loading overview](overview.md); for
temporal representation across engines see [temporal](../temporal.md); for
data-model quirks (dotted headers, duplicate header columns, merged foreign
keys, multi-valued fields) see [inconsistencies](../inconsistencies.md). The
engine adapter design is described in [architecture](../architecture.md).

## Engine and image

| Property | Value | Source |
| --- | --- | --- |
| Image | `arangodb:3.12` | `docker/arangodb.compose.yml:3` |
| Container name | `arangodb-graphonaut` | `docker/arangodb.compose.yml:4` |
| Port | `8529:8529` (HTTP REST API + web UI) | `docker/arangodb.compose.yml:5-6` |
| Root password | `ARANGO_ROOT_PASSWORD: password` | `docker/arangodb.compose.yml:7-8` |
| Data volumes | `arangodb_data` -> `/var/lib/arangodb3`, `arangodb_apps` -> `/var/lib/arangodb3-apps` | `docker/arangodb.compose.yml:9-15` |

The database `graphonauts` is created on the `_system` database at connect time
if it does not already exist (`adapters/arangodb/python_arango_async/client.py:60-64`).
`arangoimport` runs *inside* the same container as the server and connects back
over `tcp://localhost:8529` as `root` (`adapters/arangodb/load.py:65-87`).

## CSV archive variant

The adapter declares `CSV_VARIANT = "CsvCompositeMergeForeign-StringDateFormatter"`
(`adapters/arangodb/__init__.py:37`) -- the same archive Neo4j and Memgraph use.
The loader expects it extracted at
`data/raw/sf1/social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/`
with `static/` and `dynamic/` subtrees
(`adapters/arangodb/load.py:801`, `adapters/arangodb/__init__.py:34`). If the directory is
missing, the load aborts with a `FileNotFoundError` pointing at the LDBC
download page (`adapters/arangodb/load.py:839-845`).

Two properties of this variant drive the preprocessing:

- **Composite-merged foreign keys**: single-cardinality relationships are
  embedded as FK columns inside the vertex CSVs (e.g. `Person.place`,
  `Post.creator`), rather than living in dedicated edge files. The loader emits
  those edges by re-reading the vertex file and reading the FK column
  (`adapters/arangodb/load.py:642-684`).
- **`StringDateFormatter`**: timestamps arrive as ISO-8601 strings with an
  RFC-822-style `+0000` offset, matching ArangoDB's string-based date idiom
  (`adapters/arangodb/__init__.py:37-47`; see [Preprocessing](#preprocessing)).

## Load mechanism

The loader uses the native `arangoimport` CLI, not the driver's
`Collection.import_bulk()`, invoked as
`docker exec -i arangodb-graphonaut /usr/bin/arangoimport ...` with JSONL piped
to its stdin (`adapters/arangodb/load.py:1-6`, `66-67`, `121-150`). The fixed
argument set is (`adapters/arangodb/load.py:72-87`):

```
--server.endpoint tcp://localhost:8529
--server.username root  --server.password password
--server.database graphonauts
--type jsonl  --file -  --progress false
```

Design points, verified in `load.py`:

- **stdin streaming, no JSONL on disk.** `--file -` makes `arangoimport` read
  JSON Lines from stdin; Python encodes one JSON object per row
  (`json.dumps(..., ensure_ascii=False)` + newline, UTF-8) and writes it
  straight to the subprocess (`adapters/arangodb/load.py:116-118`, `177-183`).
  No intermediate file and no `docker cp`.
- **Same server endpoint as `import_bulk`.** `arangoimport` POSTs to
  `/_api/import`, the same endpoint the `python-arango-async`
  `Collection.import_bulk()` path hits, so server-side ingest is identical; the
  documented rationale for choosing the CLI is that it ships in the same image
  and lets the thesis cite the spec's preferred-tool name
  (`adapters/arangodb/load.py:15-25`). The driver's `import_bulk` wrapper still
  exists as an alternative
  (`adapters/arangodb/python_arango_async/client.py:101-126`).
- **Edges ship bare IDs.** Edge documents carry `_from`/`_to` as bare LDBC IDs
  (e.g. `{"_from": "933", "_to": "42"}`); the CLI flags
  `--from-collection-prefix` / `--to-collection-prefix` prepend the vertex
  collection name server-side (`adapters/arangodb/load.py:27-30`, `139-149`).
  Edge collections are pre-created with the edge type by the schema step, so
  `--create-collection` is never passed (`adapters/arangodb/load.py:139-145`).
- **Backpressure is bounded.** stdout/stderr are drained in background tasks so
  the subprocess cannot block on a full pipe; stdin is drained every
  `CHUNK_ROWS` rows, and a non-zero exit raises `RuntimeError` with the tail of
  the captured stderr (`adapters/arangodb/load.py:153-196`).

CSV parsing uses the stdlib `csv` module with a `|` delimiter and **positional**
column keys per file; the header row is skipped and columns are mapped by
position (`adapters/arangodb/load.py:95-113`). Positional mapping sidesteps the
duplicate `Person.id` headers in `person_knows_person_0_0.csv` and the dotted
`Forum.id` header in `post_0_0.csv` without per-file special-casing
(`adapters/arangodb/load.py:98-102`; see [inconsistencies](../inconsistencies.md)).

The overall pipeline (`adapters/arangodb/load.py:803-827`) runs in order: clear
database -> create collections -> load 8 vertex collections -> load 23 edge
collections -> create secondary indices -> create named graph.

## Schema and DDL step

Collections, indices, and the named graph are all created through the
`python-arango-async` client, not `arangoimport`
(`adapters/arangodb/load.py:854-865`; `python_arango_async/client.py::acreate_collection`, `python_arango_async/client.py::acreate_graph`).

- **8 vertex (document) collections**, PascalCase to match LDBC labels:
  `Person`, `Forum`, `Post`, `Comment`, `Tag`, `TagClass`, `Place`,
  `Organisation` (`adapters/arangodb/_shared/schema.py:33-42`).
- **23 edge collections**, snake_case, each created with the edge collection
  type (`adapters/arangodb/_shared/schema.py:52-79`;
  `client.py:93-99`). Every edge collection has a canonical key matching an
  `EXPECTED_COUNTS_SF1` entry and a `(from, to)` pair for the named graph
  (`_shared/schema.py:52-77`).
- **Named graph `graphonauts`**, created post-load from the edge definitions;
  it is metadata only (no data duplication) and enables `GRAPH "graphonauts"`
  AQL traversal syntax (`_shared/schema.py:82-87`;
  `client.py:143-147`). It is dropped with `drop_collections=False` on clear
  (`client.py:149-153`).

A clean run first drops the graph, then every edge collection, then every
vertex collection (`adapters/arangodb/load.py:847-853`), so re-running the load
is idempotent.

Deterministic `_key` values are built directly from the LDBC integer IDs (e.g.
`{"_key": "933"}`), so no `MATCH`-style lookups are needed during edge ingest --
edges reference their endpoints by composed `_id` (`Person/933`) resolved
server-side from the bare ID plus the prefix flags
(`adapters/arangodb/load.py:356-432`, `_shared/schema.py:22-26`).

## Preprocessing

Per-row transforms build each document before it is serialized
(`adapters/arangodb/load.py:356-432`, `516-621`). The transformations that
matter for fidelity:

| Concern | Handling | Source |
| --- | --- | --- |
| Dates/datetimes | No native date type; stored as ISO-8601 strings. `_iso_zulu` rewrites the archive's trailing `+0000` offset to canonical `Z`, which ArangoDB's `DATE_TIMESTAMP` accepts (the bare `+0000` form returns `null`) | `load.py:275-289` |
| `birthday` | Plain calendar date (`YYYY-MM-DD`), stored verbatim; empty value becomes `null` | `load.py:287-288`, `391` |
| Multi-valued `email` / `language` | Semicolon-separated merged columns split into JSON arrays via `_split_or_empty`; empty/absent becomes `[]` | `load.py:268-272`, `395-396` |
| Integer coercion | `id` and `length` cast to `int` (`length` defaults to `0` when blank); edge `classYear` / `workFrom` cast to `int` | `load.py:356-432`, `601`, `605` |
| Dotted / duplicate headers | Bypassed by positional column keys, not renaming | `load.py:95-113` |
| Merged-FK empty values | Transform returns `None` for rows with an empty FK column, so no edge is emitted | `load.py:516-549`, `572-581` |

The `creationDate` / `joinDate` fields on both vertices and edges pass through
`_iso_zulu` (`load.py:392`, `405`, `427`, `585`, `589`, `593`, `609`). See
[temporal](../temporal.md) for how this compares to the integer-epoch storage
other engines use, and [inconsistencies](../inconsistencies.md) for the merged
foreign key and multi-valued column quirks.

## Batching, parallelism, and tuning

- **Chunk size.** CSV rows are read in batches of `CHUNK_ROWS = 10_000`
  (`adapters/arangodb/load.py:63`). This is a memory/drain granularity, not a
  separate import request -- a single `arangoimport` process consumes the whole
  file stream for its collection.
- **One subprocess per collection.** Single-output vertex and edge steps stream
  through one `arangoimport` process (`adapters/arangodb/load.py:867-880`,
  `882-915`).
- **Multi-output edges run N processes in parallel.** `post_0_0.csv` populates
  3 edge collections and `comment_0_0.csv` populates 4; each is read once and
  each row's per-output edges are dispatched to the matching subprocess stdin,
  with all subprocesses drained together after every chunk
  (`adapters/arangodb/load.py:199-265`, `685-709`). Memory stays bounded to one
  chunk × N outputs.
- **Steps run sequentially.** `VERTEX_STEPS` then `EDGE_STEPS` are awaited in a
  plain loop (`adapters/arangodb/load.py:815-819`); parallelism exists *within*
  a multi-output edge step, not across steps.
- **Client timeout.** The `python-arango-async` HTTP client (used for
  schema/DDL, not the CLI ingest) is configured with a 900-second total request
  timeout (`python_arango_async/client.py:48`).

## Index strategy

ArangoDB auto-creates a unique index on `_key` for every collection, so vertex
lookups by ID and edge FK resolution are handled without any explicit
load-time index (`adapters/arangodb/_shared/schema.py:21-26`). No temporary
pre-load index is built.

Nine **persistent** (RocksDB-backed) secondary indices are created after all
data is loaded (`adapters/arangodb/_shared/schema.py:95-106`;
`load.py:860-863`; `client.py:128-134`):

| Collection | Field(s) |
| --- | --- |
| `Person` | `creationDate` |
| `Person` | `email[*]` (array index over the multi-valued field) |
| `Post` | `creationDate` |
| `Comment` | `creationDate` |
| `Forum` | `title` |
| `Tag` | `name` |
| `TagClass` | `name` |
| `Place` | `name` |
| `Organisation` | `name` |

These target read-side query needs and are built on fully-loaded data.

## Caveats and limitations

- **No native date type.** Temporals are ISO-8601 strings; range and sort
  semantics rely on lexicographic ordering of the canonical `Z` form. Any query
  or comparison must use the same string shape the loader emits
  (`load.py:275-289`). See [temporal](../temporal.md).
- **Two representations across engines.** This adapter stores dates as strings
  while the Neo4j/Memgraph adapters store epoch integers; cross-engine result
  parity depends on both being interpreted consistently
  (`adapters/arangodb/__init__.py:37-47`).
- **Property-graph subset of a multi-model engine.** LDBC is mapped onto
  ArangoDB's document + edge collection model; the named graph is metadata only
  and adds no data (`_shared/schema.py:16-19`, `adapters/arangodb/__init__.py:6-13`).
- **Single-shard file assumption.** `VERTEX_STEPS` / `EDGE_STEPS` reference
  fixed `_0_0.csv` filenames; a differently-sharded archive (`_0_1`, `_1_0`)
  would require globbing each shard (`adapters/arangodb/load.py:451-793`).
- **Root credentials are hard-coded.** The compose password and the CLI
  `--server.password` are both literal `password`
  (`docker/arangodb.compose.yml:8`, `load.py:79-80`) -- acceptable for a local
  benchmark harness, not for any shared deployment.
- **Container name is hard-coded** to `arangodb-graphonaut`
  (`load.py:66`), so `docker exec` targets that specific container regardless of
  Compose project naming.

## Running the load

```bash
docker compose -f docker/arangodb.compose.yml up -d
uv run graphonauts load arangodb
uv run graphonauts verify arangodb
```

The `verify` gate checks 8 vertex counts, 2 unwound multi-valued counts
(`Person_email`, `Person_speaks`), and 23 edge counts against `EXPECTED_COUNTS_SF1`.
