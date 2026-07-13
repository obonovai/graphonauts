# Loading -- Dgraph

## Summary

Dgraph loads the LDBC SNB SF1 dataset with the native offline **`dgraph bulk`** tool. The Python loader streams every LDBC CSV through a per-file emitter into a single gzipped RDF N-Quads file (`snb.rdf.gz`) plus a `schema.txt`, `docker cp`s both into the running `zero` container, and runs `dgraph bulk` inside `zero` to generate the posting-list directory offline. Alpha is profile-gated and boots only after bulk finishes, reading the just-generated `p` directory. Dgraph has no first-class edge objects: every LDBC relationship becomes a `[uid]` predicate on the source node, and the six attributed edges carry their scalar property as a Dgraph *facet* rather than a reified node. The load is verified against `EXPECTED_COUNTS_SF1` at 33/33 checks (8 vertex types + 2 multi-valued Person string counts + 23 edge types).

**Scope.** This doc owns the Dgraph loading path only. For the LDBC schema, entity/edge cardinalities, and CSV archive layout see [dataset](../dataset.md); for data-model quirks (multi-valued fields, reserved-word renames, shared integer IDs across types, edge-property handling) see [inconsistencies](../inconsistencies.md); for cross-engine loading context see the [loading overview](overview.md); for datetime handling across engines see [temporal](../temporal.md). Client/driver internals and measurement methodology live under [measurement](../measurement/server-time.md).

## Engine, image, and ports

| Property | Value | Source |
| --- | --- | --- |
| Image | `dgraph/dgraph:v25.3.0` (both services) | `docker/dgraph.compose.yml:16,48` |
| Services | `dgraph-zero` (coordinator), `dgraph-alpha` (query/mutation server) | `docker/dgraph.compose.yml:15,47` |
| Zero container | `dgraph-zero-graphonaut` | `docker/dgraph.compose.yml:17` |
| Alpha container | `dgraph-alpha-graphonaut` | `docker/dgraph.compose.yml:49` |
| Zero ports | `5080` gRPC (alpha->zero, bulk->zero), `6080` HTTP admin | `docker/dgraph.compose.yml:18-20` |
| Alpha ports | `8080` HTTP (GraphQL, admin), `9080` gRPC (pydgraph) | `docker/dgraph.compose.yml:53-55` |
| Shared volume | `dgraph_data:/dgraph` mounted in both services | `docker/dgraph.compose.yml:24,57,67-68` |

`dgraph-alpha` is behind `profiles: ["runtime"]` (`docker/dgraph.compose.yml:50`), so `docker compose up -d` with no profile starts **only** `zero`. This is deliberate: `dgraph bulk` requires alpha to not be running while it writes the posting lists (`src/graphonauts/adapters/dgraph/load.py:1-6`; `docker/dgraph.compose.yml:37-42`). Alpha's command points `--postings=/dgraph/bulk-out/0/p` at the exact directory bulk produces in the shared volume (`docker/dgraph.compose.yml:63`), and opens its admin endpoint with `--security=whitelist=0.0.0.0/0` so the framework can HTTP health-check it (`docker/dgraph.compose.yml:64`).

## CSV archive variant

**`CsvMergeForeign-StringDateFormatter`** -- the same archive Postgres uses (`src/graphonauts/adapters/dgraph/__init__.py:53`). Two consequences drive the loader:

- **`StringDateFormatter`** ships ISO-8601 datetime strings such as `2010-02-14T15:32:10.447+0000`. Dgraph's strict RFC 3339 `datetime` parser rejects the `+0000` (no-colon) offset, so the loader rewrites it to `+00:00` before emission (`src/graphonauts/base/temporal.py:25-37`; applied in `src/graphonauts/adapters/dgraph/load.py:147`). See [temporal](../temporal.md).
- **`CsvMergeForeign`** keeps Person's multi-valued `email` and `language` in separate junction CSVs (`person_email_emailaddress_0_0.csv`, `person_speaks_language_0_0.csv`) rather than merged columns (`src/graphonauts/adapters/dgraph/__init__.py:59-63`; `src/graphonauts/adapters/dgraph/load.py:551-553`). The loader makes one extra pass per junction file, emitting one triple per row (see [Preprocessing](#preprocessing)).

The dataset root the loader reads from is `data/raw/sf1/social_network-sf1-CsvMergeForeign-StringDateFormatter/` (`src/graphonauts/adapters/dgraph/load.py:573`); a missing directory raises with a download hint (`src/graphonauts/adapters/dgraph/load.py:601-607`).

## Load mechanism

The loader (`src/graphonauts/adapters/dgraph/load.py`) uses **`dgraph bulk`**, Dgraph's offline single-pass posting-list builder, invoked inside the `zero` container via `docker exec`. `aload()` runs four phases (`src/graphonauts/adapters/dgraph/load.py:576-597`):

1. **Build RDF stage** (`_build_stage`, `src/graphonauts/adapters/dgraph/load.py:609-635`). Every source CSV is streamed through its emitter and written line-by-line into a single gzipped `snb.rdf.gz`; `schema.txt` is written alongside it into the host staging dir `data/dgraph-staging/` (`src/graphonauts/adapters/dgraph/load.py:76,620-624`). Nothing accumulates in Python beyond one chunk, so memory stays bounded.
2. **Ship stage to zero** (`_ship_stage_to_zero`, `src/graphonauts/adapters/dgraph/load.py:637-660`). The container staging dir and bulk-output dir are `rm -rf`'d, the staging dir is recreated, then `docker cp <host>/. <zero>:/dgraph/staging` copies the contents in. `docker cp` (rather than a bind mount) sidesteps the Docker Desktop macOS bind-mount sync issue where post-startup host writes are silently dropped through grpcfuse (`src/graphonauts/adapters/dgraph/load.py:16-20`).
3. **Run bulk** (`_run_bulk`, `src/graphonauts/adapters/dgraph/load.py:662-691`). See below.
4. **Start alpha** (`_start_alpha`, `src/graphonauts/adapters/dgraph/load.py:693-722`). `docker compose --profile runtime up -d` brings alpha up on top of the running zero; the loader then waits (via `ContainerManager.wait_for_healthy`, 300 s timeout) for alpha's `"gRPC server started"` log line before returning (`src/graphonauts/adapters/dgraph/__init__.py:75-78`; `src/graphonauts/adapters/dgraph/load.py:714-722`).

**Why `dgraph bulk`.** It is the fastest path: an offline builder that generates the posting-list directory while alpha is down, after which alpha boots against that directory ready to serve (`src/graphonauts/adapters/dgraph/load.py:1-6`). It has no stdin support and requires the file on disk inside its container, which is why the loader stages to disk and `docker cp`s in (`src/graphonauts/adapters/dgraph/load.py:15-20`). pydgraph (the query-time driver) has no bulk equivalent -- bulk is not an online RPC (`src/graphonauts/adapters/dgraph/__init__.py:14-17`).

The exact bulk invocation (`src/graphonauts/adapters/dgraph/load.py:671-691`):

```
docker exec dgraph-zero-graphonaut \
  dgraph bulk \
    --zero localhost:5080 \
    --files /dgraph/staging/snb.rdf.gz \
    --schema /dgraph/staging/schema.txt \
    --out /dgraph/bulk-out \
    --map_shards 1 --reduce_shards 1 \
    --replace_out
```

Only one gzipped RDF file is produced even though `--files` accepts a comma-separated list, because bulk processes files sequentially -- multiple files buy nothing over one large `snb.rdf.gz` (`src/graphonauts/adapters/dgraph/load.py:7-13`).

### Two-container lifecycle and memory accounting

`docker compose up -d` starts zero only; the loader brings alpha up post-bulk (`src/graphonauts/adapters/dgraph/load.py:22-29`). Both containers are registered for monitoring as a list (`src/graphonauts/adapters/dgraph/__init__.py:41`), and the framework's `MultiServerMemoryMonitor` aggregates memory across both: alpha contributes 0 until it boots (a `NotFound` lookup resolves to 0), then its full footprint afterward, so the load delta captures alpha's startup cost as well as bulk's (`src/graphonauts/adapters/dgraph/load.py:22-29`; `src/graphonauts/adapters/dgraph/__init__.py:19-22`). See [server memory](../measurement/server-memory.md).

## Schema / DDL step

Dgraph models everything as predicates on nodes; there are no first-class edge objects. A "Person knows Alice" fact is a uid-list predicate (`knows: [uid]`) on the Person node pointing at Alice, plus a `<dgraph.type>` predicate on each node carrying its LDBC label (`src/graphonauts/adapters/dgraph/_shared/schema.py:1-6`).

The DQL schema lives as a Python string, `DQL_SCHEMA`, in `src/graphonauts/adapters/dgraph/_shared/schema.py::DQL_SCHEMA`. It is written to the host stage as `schema.txt` (`src/graphonauts/adapters/dgraph/load.py:620`) and passed to `dgraph bulk` via `--schema` (`src/graphonauts/adapters/dgraph/load.py:682-683`). Bulk applies the schema before ingest -- there is no separate `alter` call (`src/graphonauts/adapters/dgraph/load.py:36-39`). The schema declares, in order:

- **8 vertex types** (PascalCase LDBC labels): `Person`, `Forum`, `Post`, `Comment`, `Tag`, `TagClass`, `Place`, `Organisation`, each `type {…}` block enumerating its predicates so DQL `type(X)` traversals resolve (`src/graphonauts/adapters/dgraph/_shared/schema.py:52-61,185-273`).
- **23 edge predicates** (snake_case), all declared `[uid] @reverse` (`src/graphonauts/adapters/dgraph/_shared/schema.py:69-93,161-183`).
- **Scalar predicates** -- string, int, and datetime fields (`src/graphonauts/adapters/dgraph/_shared/schema.py:112-156`).

Each vertex also gets an `ldbc_id` int predicate carrying the original LDBC integer ID (identity in the RDF is the blank node; `ldbc_id` preserves the numeric ID for downstream queries) (`src/graphonauts/adapters/dgraph/_shared/schema.py:108-112`; `src/graphonauts/adapters/dgraph/load.py:266`).

## Preprocessing

Handled entirely on the Python side while streaming CSVs to N-Quads. For the cross-engine catalogue of these quirks see [inconsistencies](../inconsistencies.md).

| Concern | Handling | Source |
| --- | --- | --- |
| Headers / duplicate columns | Position-based column mapping (`csv.reader` with `delimiter="|"`, skip header, `zip(keys, row)`) so duplicate `Person.id` headers in junction files need no special-casing | `src/graphonauts/adapters/dgraph/load.py:84-103` |
| Datetimes | `+0000` -> `+00:00` normalisation, then emitted as `"…"^^<xs:dateTime>` | `src/graphonauts/adapters/dgraph/load.py:144-147`, `src/graphonauts/base/temporal.py:25-37` |
| Multi-valued strings | `email` / `speaks` emitted as repeated identical-predicate triples on the same Person subject (one per junction-file row), matching Dgraph's `[string]` list semantics | `src/graphonauts/adapters/dgraph/load.py:401-416`; `src/graphonauts/adapters/dgraph/_shared/schema.py:147-149` |
| Reserved word `type` | Place / Organisation subtype column renamed `type_label` (DQL keyword collision) | `src/graphonauts/adapters/dgraph/load.py:271,309`; `src/graphonauts/adapters/dgraph/_shared/schema.py:142` |
| Global-predicate collisions | `Person.language` -> `speaks`; `Post.language` -> `post_language` (predicates are global in Dgraph, not per-type, so identically-named LDBC fields would collide) | `src/graphonauts/adapters/dgraph/_shared/schema.py:8-18`; `src/graphonauts/adapters/dgraph/load.py:361,414-416` |
| Shared integer IDs across types | Typed blank-node identifiers `_:<Label>_<id>` (e.g. `_:Person_933`, `_:Place_1353`) so distinct LDBC types never collide on a shared integer ID; bulk assigns one UID per unique blank-node id | `src/graphonauts/adapters/dgraph/load.py:113-122` |
| String escaping | Minimal N-Quads escape (backslash, quote, `\n`, `\r`, `\t`) | `src/graphonauts/adapters/dgraph/load.py:125-129` |
| Empty values | Empty/absent cells emit no triple, so optional FK columns are safe to attempt unconditionally | `src/graphonauts/adapters/dgraph/load.py:132-147` |

Each vertex emitter yields the node's type triple, `ldbc_id`, scalar properties, **and** any merged FK edge triples in one CSV pass (e.g. `_emit_post` emits `post_has_creator`, `container_of`, and `post_is_located_in` alongside the Post node) (`src/graphonauts/adapters/dgraph/load.py:349-374`). The `container_of` edge (Forum->Post) is emitted on the Forum side so the Forum's uid-list grows with each post (`src/graphonauts/adapters/dgraph/load.py:369-372`).

### Edge properties as facets

LDBC carries a scalar property on six edges: `creationDate` on `KNOWS` / `LIKES_POST` / `LIKES_COMMENT`, `joinDate` on `HAS_MEMBER`, `classYear` on `STUDY_AT`, and `workFrom` on `WORK_AT`. These are stored as Dgraph **facets** on the uid predicate -- the loader appends an RDF facet clause between the object and the terminating `.` (`src/graphonauts/adapters/dgraph/load.py:176-185`), for example:

```
_:Person_933 <knows> _:Person_1129 (creationDate=2010-02-14T15:32:10.447+00:00) .
_:Person_933 <study_at> _:Organisation_5049 (classYear=2011) .
```

Facets keep each edge a single uid predicate -- no reification -- so edge cardinalities stay identical to every other engine (`src/graphonauts/adapters/dgraph/_shared/schema.py:30-40`). Two properties of the facet encoding are load-critical:

- **Schemaless.** Facets need no `schema.txt` entry, so `DQL_SCHEMA` is unchanged (`src/graphonauts/adapters/dgraph/load.py:182-183`; `src/graphonauts/adapters/dgraph/_shared/schema.py:37-38`).
- **Unquoted, auto-typed by value.** Facet values are emitted without quotes so Dgraph's facet parser auto-detects the type: a bare RFC-3339 datetime becomes a `DATETIME` facet, a bare integer becomes an `INT` facet. A quoted datetime would be stored as a literal STRING facet (losing the temporal type); a quoted integer like `"2011"` would instead match a `YYYY` time format and be mis-stored as a datetime -- so the value must stay bare (`src/graphonauts/adapters/dgraph/load.py:150-173`). Datetime facet values reuse the same `+00:00` normalisation as the node datetime predicates (`src/graphonauts/adapters/dgraph/load.py:160-162`).

Facets are not indexable, but no other engine indexes these edge properties either, so cross-engine access-path parity holds (`src/graphonauts/adapters/dgraph/_shared/schema.py:38-39`).

## Batching, parallelism, and tuning knobs

| Knob | Value | Effect | Source |
| --- | --- | --- | --- |
| `CHUNK_ROWS` | `50_000` | Rows read per CSV chunk; bounds peak Python memory to ~one chunk × per-row triple count (gzip write is line-by-line, no triple accumulation) | `src/graphonauts/adapters/dgraph/load.py:67,609-635` |
| `--map_shards` / `--reduce_shards` | `1` / `1` | Single `0/p` output directory, which alpha's `--postings` targets; multi-shard bulks are for distributed alpha clusters (out of scope) | `src/graphonauts/adapters/dgraph/load.py:31-34,684-688`; `docker/dgraph.compose.yml:63` |
| `--replace_out` | set | Clears the output directory before writing so re-runs against the same container don't mix stale and fresh data | `src/graphonauts/adapters/dgraph/load.py:666-669,689` |
| RDF file count | 1 (`snb.rdf.gz`, gzipped) | Bulk reads files sequentially; one large file is equivalent to many | `src/graphonauts/adapters/dgraph/load.py:7-13,622-624` |

The load runs as a single bulk process; there is no client-side transaction, no `MATCH`/upsert lookups, and no per-query index setup or teardown -- the indices are baked into the schema and applied by bulk (`src/graphonauts/adapters/dgraph/_shared/schema.py:42-43`).

## Index strategy

All indices are declared in `DQL_SCHEMA` and applied during `dgraph bulk --schema schema.txt` -- load-time, never per-query (`src/graphonauts/adapters/dgraph/_shared/schema.py:42-43`).

| Predicate(s) | Index | Rationale (per schema comments) | Source |
| --- | --- | --- | --- |
| `ldbc_id` | `@index(int)` | LDBC integer-ID lookups | `src/graphonauts/adapters/dgraph/_shared/schema.py:112` |
| `name` | `@index(exact)` | Country-residence equality (`eq(name, $country)`) and prefix scans | `src/graphonauts/adapters/dgraph/_shared/schema.py:134` |
| `type_label` | `@index(exact)` | Subtype discriminator lookups | `src/graphonauts/adapters/dgraph/_shared/schema.py:142` |
| `email`, `speaks` | `@index(exact)` (on the `[string]` lists) | Indexed lookups on the multi-valued strings | `src/graphonauts/adapters/dgraph/_shared/schema.py:148-149` |
| `creationDate`, `birthday` | `@index(year)` (datetime) | Datetime range scans | `src/graphonauts/adapters/dgraph/_shared/schema.py:156-157` |
| 23 edge predicates | `@reverse` | Backward traversal (`~knows`, `~has_member`) without a second pass; the reverse direction is auto-indexed | `src/graphonauts/adapters/dgraph/_shared/schema.py:159-183` |

**Deliberately non-indexed:** `firstName` / `lastName` (left as scan-path columns for non-indexed point-lookup and sort-without-index comparison queries), plus `title`, `gender`, `url`, `imageFile`, `content`, `locationIP`, `browserUsed`, `post_language`, and `length` (`src/graphonauts/adapters/dgraph/_shared/schema.py:114-152`). `<dgraph.type>` is auto-indexed and backs `func: type(X)` type counts (`src/graphonauts/adapters/dgraph/_shared/schema.py:24-28`).

## Caveats and limitations

- **Re-runs require a clean volume.** `--replace_out` clears bulk's output directory, but zero's UID-lease state persists in the `dgraph_data` named volume. A clean re-load is `docker compose -f docker/dgraph.compose.yml down -v && up -d`, then `uv run graphonauts load dgraph`. (Grounding claim about the exact re-run protocol -- see "unverified" below; the `--replace_out` behaviour and the persistent named volume are confirmed in source at `src/graphonauts/adapters/dgraph/load.py:666-669` and `docker/dgraph.compose.yml:24,57,67-68`.)
- **Facets are not indexable.** Edge-property filters cannot use an index; this is acceptable because no engine indexes these properties (`src/graphonauts/adapters/dgraph/_shared/schema.py:38-39`).
- **Predicates are global, not per-type.** Any two identically-named LDBC fields would collide across types, which is why `Person.language`/`Post.language`/`type` are renamed (`src/graphonauts/adapters/dgraph/_shared/schema.py:8-18`). See [inconsistencies](../inconsistencies.md).
- **`docker cp`, not bind mount.** Deliberate, to avoid the Docker Desktop macOS grpcfuse sync issue with post-startup host writes (`src/graphonauts/adapters/dgraph/load.py:16-20`).
- **Memory monitor spans both containers.** The reported load memory includes both bulk's footprint in zero and alpha's startup allocation (`src/graphonauts/adapters/dgraph/load.py:22-29`). See [server memory](../measurement/server-memory.md).

## Verification

The load is validated by `uv run graphonauts verify dgraph` against `EXPECTED_COUNTS_SF1`: 33 checks -- 8 vertex-type counts, 2 multi-valued Person string counts (`Person_email`, `Person_speaks`, via `sum(count(predicate))`), and 23 edge-type counts (`src/graphonauts/adapters/dgraph/_shared/schema.py:19-21,64-95`). See [dataset](../dataset.md) for the expected cardinalities.
