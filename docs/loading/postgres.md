# Loading -- PostgreSQL

PostgreSQL is the relational reference baseline of the benchmark: one adapter, one loading path, and the correctness oracle that every graph database's row counts are compared against (`adapters/postgres/__init__.py:6-9`). It loads the LDBC SNB SF1 dataset with a native three-phase ETL -- apply DDL without indexes, stream each CSV into its table with libpq `COPY`, then build indexes and `ANALYZE` (`adapters/postgres/load.py:1-11`). There is no OGM tier: `CLIENTS` registers a single `asyncpg` client and Postgres is framed as a reference baseline rather than a subject of study (`adapters/postgres/__init__.py:6-9,38-51`).

**Scope.** This doc covers only how Postgres ingests SF1. For the shared LDBC schema and expected entity/edge counts see [dataset](../dataset.md); for how the relational model diverges from the property-graph model (merged foreign keys, split `reply_of`, junction tables for multi-valued properties) see [inconsistencies](../inconsistencies.md); for how load time and memory are measured see [server-time](../measurement/server-time.md) and [server-memory](../measurement/server-memory.md); for the cross-database loading comparison see [loading overview](overview.md).

## Engine and image/ports

| Property | Value | Source |
|---|---|---|
| Image | `postgres:17-alpine` | `docker/postgres.compose.yml:3` |
| Container name | `postgres-graphonaut` | `docker/postgres.compose.yml:4` |
| Port mapping | host `5433` -> container `5432` | `docker/postgres.compose.yml:6` |
| Database / user | `graphonaut` / `graphonaut` | `docker/postgres.compose.yml:7-9` |
| Driver | `asyncpg` (async libpq protocol) | `adapters/postgres/__init__.py:38-40` |
| `shared_buffers` | `1GB` | `docker/postgres.compose.yml:17` |
| `maintenance_work_mem` | `512MB` | `docker/postgres.compose.yml:19` |
| `max_wal_size` | `4GB` | `docker/postgres.compose.yml:15` |
| `shm_size` | `1gb` | `docker/postgres.compose.yml:11` |

Host port `5433` is chosen deliberately to avoid a Homebrew Postgres already listening on `5432` (`docker/postgres.compose.yml:6`). The client connects to `localhost:5433` (`adapters/postgres/asyncpg/client.py:28-33`).

The server tuning knobs are set at container start via `command` overrides (`docker/postgres.compose.yml:12-19`). `maintenance_work_mem=512MB` and `max_wal_size=4GB` in particular benefit the bulk-load path: the former speeds the post-load index builds, and the larger WAL ceiling reduces checkpoint frequency during the large `COPY` streams.

## CSV archive variant

Postgres loads the **`CsvMergeForeign-StringDateFormatter`** variant of the SF1 archive (`adapters/postgres/__init__.py:29`). This choice drives the schema and the file-to-table mapping:

- **Merged foreign keys** -- a vertex's outgoing single-cardinality edges are merged into the vertex's own CSV as FK columns, so there is no separate edge file for them (`_shared/schema.py:7-13`). Consequently `post_0_0.csv` already carries `creator_person_id`, `forum_id`, and `place_id`, and these become FK columns on the `post` table rather than junction tables (`load.py:77-93`, `_shared/schema.py:154-167`). Dedicated edge files exist only for many-to-many edges and edges with extra properties (`_shared/schema.py:10-13`).
- **StringDateFormatter** -- timestamp columns arrive as ISO 8601 strings (e.g. `2010-01-01T00:00:00.000+0000`) and birthdays as ISO dates (e.g. `1989-01-08`); Postgres `COPY` parses both natively into `TIMESTAMP WITH TIME ZONE` and `DATE` columns (`_shared/schema.py:15-21`). See [Preprocessing](#preprocessing) below.

The archive is expected under `data/raw/sf1/social_network-sf1-CsvMergeForeign-StringDateFormatter/` with `static/` and `dynamic/` subtrees; the exact per-file layout with `_0_0` shard suffixes is enumerated in `COPY_SPECS` (`load.py:13-21,48-121`). `DATA_RAW_PATH` resolves to `<project>/data/raw` and the dataset root is `DATA_RAW_PATH / "sf1" / "social_network-sf1-<variant>"` (`adapters/postgres/__init__.py:26`, `load.py:135`).

The choice is independent of other adapters: each declares its own `CSV_VARIANT` in its package `__init__.py`. Neo4j, for example, uses a different variant tuned to `LOAD CSV` -- see [neo4j](neo4j.md).

## Load mechanism

The loader is `PostgresLoader.aload()` (`load.py:124-158`). It uses **asyncpg's `copy_to_table`**, which streams a file to the server in libpq's text/CSV `COPY` format with no client-side parsing (`load.py:6-9,196-211`). The rationale, from the module docstring: `COPY` is the fastest bulk-ingest path in Postgres, and streaming the file directly avoids row-by-row `INSERT` overhead entirely (`load.py:1-11`).

The `aload()` sequence is:

1. **Verify dataset present** -- check the dataset root and every file in `COPY_SPECS` exists; abort with a named-file error otherwise, rather than silently loading empty tables (`load.py:139,170-185`).
2. **Create schema** -- drop existing tables and run all `CREATE_STATEMENTS` (no indexes yet) (`load.py:141-143,187-190`).
3. **`COPY` each CSV** in dependency order, printing a per-table row count parsed from the `COPY <n>` command tag (`load.py:145-149,196-216`).
4. **Create indexes** from `INDEX_STATEMENTS` (`load.py:151-153,192-194`).
5. **`ANALYZE`** the whole database so the planner has fresh statistics before any query runs (`load.py:155-157`).

Each `COPY` call passes `format="csv"`, `delimiter="|"`, `header=True`, and `null=""` (`load.py:203-211`):

- LDBC CSVs are pipe-delimited, not comma-delimited (`load.py:202-206`).
- The header row is present and skipped; columns are matched positionally against the `CopySpec.columns` list, not by header name (`load.py:38-44,203-209`).
- Empty string is treated as SQL `NULL`, which is how the merged-FK layout represents an absent single-cardinality edge (`load.py:211`).

Each file is copied inside its own transaction acquired from the connection pool (`load.py:199-211`). The pool has `min_size=1, max_size=4` (`asyncpg/client.py:40-50`).

`aclear()` drops all tables via the single `DROP_STATEMENT ... CASCADE` (`load.py:159-160`, `_shared/schema.py:217-226`).

## Schema / DDL step

The DDL follows the relational reference pattern: each vertex label becomes a table; many-to-many edges become junction tables; one-to-many edges become FK columns on the "many" side (`_shared/schema.py:3-6`). `CREATE_STATEMENTS` is ordered parents-before-children so the inline FK constraints succeed during `COPY`; `DROP_STATEMENT` lists tables in reverse order and relies on `CASCADE` (`_shared/schema.py:32-33,216-226`).

Tables created (`_shared/schema.py:33-214`):

| Category | Tables |
|---|---|
| Static | `place`, `tag_class`, `tag`, `organisation` |
| Person + multi-valued props | `person`, `person_email`, `person_speaks` |
| Person edges | `knows`, `has_interest`, `study_at`, `work_at` |
| Forum | `forum`, `forum_has_member`, `forum_has_tag` |
| Post | `post`, `post_has_tag`, `likes_post` |
| Comment | `comment`, `comment_has_tag`, `likes_comment` |

FK constraints are declared **inline** (`REFERENCES`), non-deferrable, so they are enforced row-by-row during each `COPY`; this is why parents must be loaded before children (`_shared/schema.py:41,49,57,66,80,...`, `load.py:46-47`). Junction and edge tables carry composite primary keys (e.g. `knows(person_id, friend_id)`, `person_email(person_id, email)`) (`_shared/schema.py:99-104,84-88`).

`comment` carries both `reply_of_post_id` and `reply_of_comment_id` as nullable FK columns; the merged-FK archive populates exactly one per row (`_shared/schema.py:195-196`, `load.py:95-109`). This split is a model quirk covered in [inconsistencies](../inconsistencies.md).

## Preprocessing

The `StringDateFormatter` variant lets Postgres do all type coercion inside `COPY`; there is no client-side preprocessing step (`_shared/schema.py:15-21`, `load.py:8-9`):

- **Dates / timestamps** -- ISO 8601 timestamp strings parse natively into `TIMESTAMP WITH TIME ZONE`, and ISO date strings into `DATE`. No `to_timestamp()` conversion is needed at query time and range queries / date functions operate on real date types (`_shared/schema.py:15-21`, `adapters/postgres/__init__.py:29-36`). This is a key differentiator from adapters that store timestamps as `BIGINT` epoch values -- see [temporal](../temporal.md).
- **Calendar-year fields** -- `study_at.class_year` and `work_at.work_from` stay `INTEGER` because they are years, not full dates (`_shared/schema.py:19-21,117,125`).
- **Multi-valued properties** -- a person's emails and spoken languages arrive as their own CSV files and load into the `person_email` and `person_speaks` junction tables (`load.py:70-71`, `_shared/schema.py:83-96`). There is no array column; each value is a row.
- **Reserved words / headers** -- column names are lower-cased snake_case (`creation_date`, `location_ip`) that avoid SQL reserved-word collisions; the CSV header row is skipped and mapping is positional, so the CSV header text itself is not used (`load.py:203-209`).
- **NULL handling** -- empty fields map to `NULL` via `null=""` (`load.py:211`).

For the full catalogue of how the relational layout diverges from the property-graph model, see [inconsistencies](../inconsistencies.md).

## Batching / parallelism / tuning

There is **no application-level batching or chunking**: each CSV is streamed to the server in one `copy_to_table` call, and `COPY` handles the bulk transfer internally (`load.py:196-211`). Loading is **sequential** -- `COPY_SPECS` is iterated one table at a time in dependency order, and files are not copied concurrently, because inline FK constraints require parents to be committed before children load (`load.py:145-149,46-47`).

The connection pool is sized `min_size=1, max_size=4` (`asyncpg/client.py:40-50`), but the load path acquires a single connection per `COPY` and runs them serially, so the extra pool capacity is used by the verify/DDL path rather than for parallel ingest (`load.py:199-201`).

Tuning that does apply is server-side, set on the container: `shared_buffers=1GB`, `maintenance_work_mem=512MB` (accelerates the post-load index builds), `max_wal_size=4GB`, and `shm_size=1gb` (`docker/postgres.compose.yml:11-19`).

## Index strategy

Indexes are created **after** all `COPY` statements complete, then `ANALYZE` runs (`load.py:151-157`, `_shared/schema.py:23-25`). Building B-trees once over fully-loaded, sorted data is faster than maintaining them incrementally on every inserted row, and indexes are treated as part of the loaded dataset rather than the per-query benchmark (`_shared/schema.py:23-25`).

`PRIMARY KEY` constraints already create a unique B-tree on each PK, so the explicit `INDEX_STATEMENTS` list covers only non-PK indexed properties and FK columns that are not the leading column of a composite PK (`_shared/schema.py:235-237,238`). Notable entries (`_shared/schema.py:238-271`):

- **Indexed person properties** -- `person_email(email)` and `person(creation_date)`. `person.first_name`, `last_name`, `location_ip`, and `browser_used` are deliberately **not** indexed, so indexed-vs-non-indexed query pairs can target the same table without changing the index environment (`_shared/schema.py:228-237,239-241`).
- **Sort/lookup support** -- `post(creation_date)`, `comment(creation_date)`, `place(name)` (`_shared/schema.py:242-246`).
- **Edge-table trailing FKs** -- the second column of each composite PK (e.g. `knows(friend_id)`, `has_interest(tag_id)`, `likes_post(post_id)`) is indexed because it is not auto-indexed by the leading-column PK (`_shared/schema.py:247-258`).
- **Vertex FK columns** frequently joined -- `person(place_id)`, `post(creator_person_id)`, `comment(reply_of_post_id)`, `forum(moderator_person_id)`, etc. (`_shared/schema.py:259-270`).

## Caveats and limitations

- **Sequential, FK-constrained load.** Inline non-deferrable FK constraints force strict parent-before-child ordering and rule out concurrent `COPY` (`load.py:46-47`, `_shared/schema.py`). This is a correctness/simplicity choice, not a throughput-optimal one.
- **Fixed sharding assumption.** `COPY_SPECS` hard-codes `_0_0` file suffixes; an archive sharded differently (e.g. `_0_1`, `_1_0`) would need each spec to glob its shards (`load.py:48-121`).
- **Positional column mapping.** `COPY` matches CSV columns to `CopySpec.columns` positionally and skips the header (`load.py:203-209`); a change to CSV column order in a future archive would silently misalign unless the specs are updated.
- **No OGM tier.** Postgres exposes only the `asyncpg` client and is not part of the sync-vs-async or OGM comparisons (`adapters/postgres/__init__.py:6-9,38-51`).
- **Reference-oracle role.** Because the relational schema and counts define correctness for cross-database comparison, the per-table row counts printed during load double as the ground truth other adapters are checked against (`load.py:145-149`); see [dataset](../dataset.md) for the expected counts and [loading overview](overview.md) for the comparison matrix.
