# Loading NebulaGraph

NebulaGraph loads LDBC SNB SF1 through the native Go bulk loader `nebula-importer`, run as a profile-gated Docker Compose service. The importer reads the LDBC CSVs over a bind mount, creates the space/tag/edge schema itself via a `manager.hooks.before` block, and streams inserts to the `graphd` query tier. The project's own async loader (`nebula3-python`, sync Thrift wrapped onto asyncio) drives the surrounding orchestration: it waits for the storage tier to come online, stages offset-stripped copies of the temporal CSVs, generates the importer YAML, runs the importer, then builds indexes and refreshes statistics. Timestamps are stored as native `DATETIME`/`DATE`; vertex IDs are prefixed per entity type to share NebulaGraph's single VID namespace.

## Scope

This doc owns the NebulaGraph load mechanism only. For the shared LDBC schema, entity counts, and CSV column layout see [dataset](../dataset.md). For data-model quirks (multi-valued properties, reserved words, temporal offsets) see [inconsistencies](../inconsistencies.md); the temporal-storage conventions across engines are in [temporal](../temporal.md). For how NebulaGraph compares to the other engines' load paths see [loading overview](overview.md). Measurement of load time and memory is covered under [server-time](../measurement/server-time.md) and [server-memory](../measurement/server-memory.md).

## Engine and image / ports

Source: `docker/nebulagraph.compose.yml`.

The compose file defines a 9-container cluster plus a bootstrap console sidecar and a profile-gated importer:

| Tier | Service(s) | Image | Role |
|---|---|---|---|
| Meta | `metad0`, `metad1`, `metad2` | `vesoft/nebula-metad:v3.8.0` | Raft group owning cluster catalog, schema, partition leadership |
| Storage | `storaged0`, `storaged1`, `storaged2` | `vesoft/nebula-storaged:v3.8.0` | Partitioned vertex/edge data (RocksDB) |
| Graph | `graphd0`, `graphd1`, `graphd2` | `vesoft/nebula-graphd:v3.8.0` | Stateless nGQL entry point; parses, plans, dispatches to storaged |
| Console | `console` | `vesoft/nebula-console:v3.8.0` | Runs `ADD HOSTS` in a retry loop, then idles |
| Importer | `nebula-importer` | `vesoft/nebula-importer:v4` | Bulk loader (profile `importer`) |

Only `graphd0` publishes a host port: `9669:9669` (`docker/nebulagraph.compose.yml:213-214`), which `nebula3-python` on the host connects to. `graphd1`/`graphd2` are reachable only inside the `nebulagraph-net` bridge network and exist to match the upstream HA layout and to give the importer multiple write targets to load-balance across.

Every container runs `TZ=${TZ:-UTC}` (e.g. `docker/nebulagraph.compose.yml:15`), which makes the timezone-naive `DATETIME` values unambiguous (see Preprocessing). Each cluster service has an HTTP `/status` healthcheck (`docker/nebulagraph.compose.yml:25-30`) and `restart: on-failure`.

The console sidecar is required from NebulaGraph 3.0+: it runs `ADD HOSTS "storaged0":9779,"storaged1":9779,"storaged2":9779` in a 60-attempt retry loop at 1 s intervals (`docker/nebulagraph.compose.yml:286-293`). Until the storaged hosts are registered this way, metad places no partitions on them and reads/writes fail with `Storage Error: part not found`.

The importer service (`docker/nebulagraph.compose.yml:313-322`) is gated behind `profiles: ["importer"]`, so `docker compose up -d` starts only the cluster. It bind-mounts the host LDBC archive read-only at `/data/raw` and the generated-config directory at `/import`.

## CSV archive variant

Source: `src/graphonauts/adapters/nebulagraph/__init__.py:112`.

The adapter uses `CsvCompositeMergeForeign-StringDateFormatter`, the same composite-merged-foreign-key layout used by the Neo4j / Memgraph / ArangoDB / OrientDB adapters, but with the **string** date formatter. The composite-merged layout keeps each junction CSV self-contained (source and destination FK columns side by side), which maps directly onto the importer's `src.id.index` / `dst.id.index` fields. The `StringDateFormatter` emits ISO-8601 datetime strings (e.g. `2010-02-14T15:32:10.447+0000`) rather than epoch-ms longs, so NebulaGraph can store them in its native temporal types after offset stripping (see Preprocessing). The host archive root is `data/raw/sf1/social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/` (`src/graphonauts/adapters/nebulagraph/__init__.py:116`); the same path is visible inside the importer container as `DATASET_CONTAINER_ROOT` (`adapters/nebulagraph/__init__.py:119`).

Person's `email` and `language` (`speaks`) arrive as semicolon-joined columns inline in the person CSV, because the composite-merged variant has no separate `person_email_*` / `person_speaks_*` junction files. See [inconsistencies](../inconsistencies.md) for the multi-valued-property handling; NebulaGraph stores them as joined strings (see Preprocessing).

## Load mechanism

Source: `src/graphonauts/adapters/nebulagraph/load.py`.

Loading is done by `nebula-importer` (v4), a Go bulk loader, invoked as a transient compose service. The loader (`NebulaGraphLoader.aload`, `load.py:112-145`) runs these phases in order:

1. **Verify dataset present** (`load.py:151-157`) -- raises `FileNotFoundError` with download instructions if the archive directory is missing.
2. **Wait for storaged ONLINE** (`load.py:159-188`) -- polls `SHOW HOSTS` every 2 s until every returned row reports `Status: ONLINE`, with a 180 s deadline (`SHOW_HOSTS_TIMEOUT_S`, `load.py:71-72`). This runs before the importer because the importer's `before` hook issues `CREATE SPACE`, and creating a space while no storaged is online yields a space with no partition placement that needs manual recovery. During this phase the client is set to not `USE` the space, since it does not exist yet (`load.py:117`).
3. **Stage offset-stripped temporal CSVs** (`load.py:194-226`) -- see Preprocessing.
4. **Write importer config** (`load.py:228-230`) -- renders the YAML via `build_yaml()` into `docker/nebulagraph-importer/config.yaml`.
5. **Run importer** (`load.py:232-264`) -- `docker compose -f <compose> --profile importer run --rm nebula-importer`; stdout/stderr are streamed onto the host line by line, and a non-zero exit raises `RuntimeError` and aborts the load. The importer's `before` hook creates the schema and waits for heartbeat propagation before the first insert; after it exits, the client is switched to `USE` the space (`load.py:136`).
6. **Create + rebuild indexes** (`load.py:270-302`) -- see Index strategy.
7. **`SUBMIT JOB STATS`** (`load.py:308-317`) -- populates the count cache read by `SHOW STATS` at verify time.

Why the importer rather than driver `INSERT` loops: it is the preferred native ETL for NebulaGraph (`adapters/nebulagraph/__init__.py:17-26`), reads CSVs directly over the bind mount, and performs the schema DDL and inserts itself. The importer connects to the docker-internal `graphd0:9669,graphd1:9669,graphd2:9669` addresses (`adapters/nebulagraph/__init__.py:169-173`, referenced by `importer_config.py:687`) to spread writes across all three graphd nodes.

The wrapped-async style of the surrounding client is mandatory: `nebula3-python` ships only a synchronous Thrift API, so the client bridges each call via `asyncio.to_thread` (`load.py:35-38`, `adapters/nebulagraph/__init__.py::CLIENTS`). The load path uses this client only for cluster readiness (`SHOW HOSTS`), post-load index DDL and `REBUILD INDEX`, and `SUBMIT JOB STATS` -- the bulk data movement is entirely inside the importer.

## Schema / DDL step

Source: `src/graphonauts/adapters/nebulagraph/_shared/schema.py`, applied via `_shared/importer_config.py`.

The space, tags, and edge types must exist before the importer's first `INSERT`, so they are created inside the importer YAML's `manager.hooks.before` block, not by the project's own client. The hook is split into two groups (`importer_config.py:662-668`), each followed by a 20 s wait:

1. `CREATE SPACE IF NOT EXISTS ldbc_snb (partition_num=24, replica_factor=1, vid_type=FIXED_STRING(32))` (`schema.py:88-94`, values from `adapters/nebulagraph/__init__.py:156-159`), then `wait: 20s`.
2. `USE ldbc_snb`, then every `CREATE TAG` and `CREATE EDGE`, then `wait: 20s`.

The waits (`HOOKS_BEFORE_WAIT_SECONDS = 20`, `schema.py:261-266`) absorb NebulaGraph's heartbeat-driven schema propagation: `CREATE SPACE` / `CREATE TAG` / `CREATE EDGE` return immediately from metad, but graphd and storaged only learn about the change on the next heartbeat tick (default `heartbeat_interval_secs` ~10 s). Without the wait, the first insert fails with `SemanticError: Space does not exist`. Splitting the wait across two groups guarantees the second wait covers tag/edge propagation, not just the space (`importer_config.py:657-661`).

Schema shape (`schema.py:105-191`):

- **8 tags** (PascalCase): `Person`, `Forum`, `Post`, `Comment`, `Tag`, `TagClass`, `Place`, `Organisation`.
- **23 edge types** (UPPER_SNAKE_CASE): `KNOWS`, `LIKES_POST`, `LIKES_COMMENT`, `HAS_INTEREST`, `STUDY_AT`, `WORK_AT`, `HAS_MEMBER`, `FORUM_HAS_TAG`, `POST_HAS_TAG`, `COMMENT_HAS_TAG`, `PERSON_IS_LOCATED_IN`, `HAS_MODERATOR`, `CONTAINER_OF`, `POST_HAS_CREATOR`, `POST_IS_LOCATED_IN`, `COMMENT_HAS_CREATOR`, `COMMENT_IS_LOCATED_IN`, `REPLY_OF_POST`, `REPLY_OF_COMMENT`, `PLACE_IS_PART_OF`, `HAS_TYPE`, `IS_SUBCLASS_OF`, `ORGANISATION_IS_LOCATED_IN`.

Property types are native: temporal columns are `DATETIME` (e.g. `Person.creationDate`, `Forum.creationDate`, `HAS_MEMBER.joinDate`) or `DATE` (`Person.birthday`), text is `STRING`, and numeric columns (`length`, `classYear`, `workFrom`) are `INT64` (`schema.py:105-191`). Edges with no LDBC property columns are declared property-less, e.g. `CREATE EDGE IF NOT EXISTS HAS_INTEREST ()` (`schema.py:171`); edges that carry a timestamp store it as `DATETIME` (`KNOWS`, `LIKES_POST`, `LIKES_COMMENT`, `HAS_MEMBER`, `schema.py:168-174`).

The tags and edges are created directly from the DDL, and the importer's source specs (`importer_config.py:266-650`) map CSV columns onto these properties by positional index. Several vertex CSVs emit inline foreign-key edges in the same pass (e.g. the post CSV emits `POST_HAS_CREATOR`, `CONTAINER_OF`, and `POST_IS_LOCATED_IN`, `importer_config.py:446-475`), so the 18 source files feed all 8 tags and 23 edges.

### VID prefixing

NebulaGraph VIDs live in a single namespace across every tag in a space, but LDBC integer IDs are unique only within an entity type (Person.id and Forum.id are independent counters). The importer's `concatItems: ["<prefix>", <col_index>]` builds prefixed VIDs from the raw IDs (`schema.py:66-81`, applied in `importer_config.py:132-139`): `person_<id>`, `forum_<id>`, `post_<id>`, `comment_<id>`, `tag_<id>`, `tagclass_<id>`, `place_<id>`, `org_<id>`. The space's `vid_type=FIXED_STRING(32)` comfortably holds the longest prefixed VID (`schema.py:66-70`, `adapters/nebulagraph/__init__.py:159`).

## Preprocessing

Sources: `src/graphonauts/adapters/nebulagraph/load.py:194-226`, `_shared/importer_config.py:58-77`, `_shared/schema.py:25-54`.

The importer performs no per-value transforms, so all data-shaping happens either as a pre-pass on disk (dates) or by the schema/config declarations (multi-valued, reserved words, column mapping). See [inconsistencies](../inconsistencies.md) for the cross-engine view of these quirks; NebulaGraph-specific handling:

- **Datetimes (offset stripping).** NebulaGraph's `DATETIME` is timezone-naive and rejects the archive's `+0000` offset suffix (`datetime("...+0000")` -> `BAD_DATA`, `load.py:196-203`). Because the importer cannot transform a value on the way in, the loader stages offset-stripped copies of the temporal-bearing CSVs before ingest. `_stage_temporal_csvs` (`load.py:194-226`) reads each file listed in `STAGED_TEMPORAL_COLUMNS` (`importer_config.py:68-77`) and, for only the datetime column indices, removes the trailing `+0000` (`2010-02-14T15:32:10.447+0000` -> `2010-02-14T15:32:10.447`). Since all containers run `TZ=UTC`, the resulting naive datetime is unambiguous. The eight staged files and their datetime columns are Person (col 5), Forum (col 2), Post (col 2), Comment (col 1), and the `KNOWS` / `LIKES_POST` / `LIKES_COMMENT` / `HAS_MEMBER` edge CSVs (col 2) (`importer_config.py:68-77`). The transform is a line-oriented `split("|")`/`join("|")` rather than a CSV round-trip, so free-text `content` fields and every non-datetime byte are untouched (`load.py:204-226`). `birthday` carries no offset and is not staged. The staged copies are written under `docker/nebulagraph-importer/staged/` (`adapters/nebulagraph/__init__.py:141-145`), visible to the importer at `/import/staged` via the existing `/import` bind mount; the importer's per-source path selection reads temporal files from the staged root and every other file from the read-only archive mount (`importer_config.py:199-216`). See [temporal](../temporal.md) for the epoch-normalization the comparison layer applies.
- **Multi-valued properties.** Person's `email` and `speaks` are stored as the semicolon-joined strings from the CSV, declared `STRING NULL` on the Person tag (`schema.py:106-118`, mapped at `importer_config.py:281-282`). NebulaGraph 3.x has a `LIST` type but cannot use it as a vertex property (`schema.py:44-49`), so the joined string is stored verbatim; queries needing per-value semantics can `SPLIT` server-side. Note the column indices: in this variant the person header ends `...|place|language|email`, so `speaks` maps to CSV index 9 and `email` to index 10 (`importer_config.py:275-282`).
- **Reserved words / case.** `type` is reserved in nGQL, so Place's and Organisation's subtype columns are renamed `placeType` and `organisationType` (`schema.py:150-157`); Post's language column is renamed `postLanguage` (`schema.py:120-130`) to avoid ambiguity and stay consistent with Dgraph's same rename. `Tag` is a reserved keyword and `Comment` is mixed-case (which nGQL auto-lowercases), so both are back-quoted in the DDL and index statements (`` `Tag` ``, `` `Comment` ``) to keep the catalog name case-preserved, matching the importer's own identifier-quoting convention (`schema.py:131-148`).
- **Headers and delimiters.** LDBC CSVs are pipe-delimited (`delimiter: "|"`) with a header row (`withHeader: true`) and unquoted fields (`lazyQuotes: false`) (`importer_config.py:206-210`); the importer skips the header and indexes data rows from 0.
- **Optional foreign keys.** Rows whose destination FK column is empty (continents with no parent place, root `TagClass`, and comments replying to only one of post/comment) are skipped by the importer's `filter.expr: Record[<col>] != ""` so no edge with a malformed VID is inserted (`importer_config.py:142-180`, e.g. `REPLY_OF_POST` at `importer_config.py:495-502`).

## Batching / parallelism / tuning knobs

Source: `src/graphonauts/adapters/nebulagraph/_shared/importer_config.py`.

Importer YAML tuning values (`importer_config.py:670-707`):

| Knob | Value | Source |
|---|---|---|
| `client.version` | `v3` | `importer_config.py:686` |
| `client.concurrencyPerAddress` | 16 | `importer_config.py:690` (`_DEFAULT_CONCURRENCY_PER_ADDRESS`, `:673`) |
| `client.retry` / `retryInitialInterval` | 3 / `1s` | `importer_config.py:691-692` |
| `manager.batch` (global default) | 512 | `importer_config.py:696` (`_DEFAULT_BATCH`, `:670`) |
| `manager.readerConcurrency` | 16 | `importer_config.py:697` (`:671`) |
| `manager.importerConcurrency` | 64 | `importer_config.py:698` (`:672`) |
| `manager.statsInterval` | `10s` | `importer_config.py:699` |

Per-source batch sizes override the global default (`Source.batch`, `importer_config.py:183-197`): `_BATCH_LARGE = 1024` for the high-row-count files (Post, Comment, and the large junction CSVs), `_BATCH_MEDIUM = 512` (Person, Forum, `STUDY_AT`, `WORK_AT`), and `_BATCH_SMALL = 128` for the small static files where a large batch would produce fewer than one batch (`importer_config.py:239-241`, applied throughout `build_sources`). Writes fan out across three graphd addresses (`importer_config.py:687`). The importer prints an aggregate completion rate in its own run log, but per-source timing is not captured (see Caveats).

## Index strategy

Source: `src/graphonauts/adapters/nebulagraph/_shared/schema.py:194-245`, applied in `src/graphonauts/adapters/nebulagraph/load.py:270-317`.

Indexes are built once, after data ingest -- not during it and not per query. Building an index in NebulaGraph is a two-step operation: `CREATE TAG/EDGE INDEX` registers the index in metad instantly, and `REBUILD ... INDEX` runs an asynchronous storage-level job that backfills it. The loader (`_create_and_rebuild_indexes`, `load.py:270-302`):

1. Issues every `CREATE TAG INDEX` (`load.py:288-290`).
2. Waits 20 s (`INDEX_PROPAGATION_WAIT_S`, `load.py:83-86`) for the new index to propagate to graphd/storaged caches; without it, `REBUILD` fires against a graphd whose schema cache lacks the index and fails with `SemanticError: Index <name> not found in space` (`load.py:280-286`).
3. Runs each `REBUILD TAG INDEX` sequentially, polling `SHOW JOB <id>` at 2 s intervals (`JOB_POLL_INTERVAL_S`, `load.py:78`) until the job's row-0 `Status` reads `FINISHED`, with a 600 s per-job deadline (`JOB_TIMEOUT_S`, `load.py:79`); `FAILED`/`STOPPED` raises (`load.py:319-359`).

The five tag indexes created (`schema.py:210-229`):

| Index | Definition |
|---|---|
| `person_email_idx` | `Person(email(128))` |
| `person_creationdate_idx` | `Person(creationDate)` |
| `post_creationdate_idx` | `Post(creationDate)` |
| `comment_creationdate_idx` | `` `Comment`(creationDate) `` |
| `place_name_idx` | `Place(name(64))` |

STRING-property indexes require an explicit prefix length (NebulaGraph rejects uncapped string indexes): 128 bytes covers semicolon-joined LDBC emails and 64 bytes covers every SF1 country/city/continent name (`schema.py:194-229`). No edge indexes are defined -- `EDGE_INDEX_DDL` is an empty dict kept as a hook point (`schema.py:231-235`). `Person.id` is the VID itself, so `FETCH PROP ON Person <vid>` is the natural point lookup and needs no separate index (`schema.py:194-208`). The `Post`/`Comment.creationDate` and `Place.name` indexes exist because NebulaGraph's distributed engine refuses `LOOKUP ON <tag>` without an indexed predicate (`schema.py:213-229`).

After the rebuilds, `SUBMIT JOB STATS` is submitted and polled to `FINISHED` (`load.py:308-317`); this refreshes the per-tag/per-edge count cache that `SHOW STATS` reads, which the verify command uses for entity counts.

## Caveats and limitations

- **Native temporal storage, offset-stripped input.** Like every adapter in this project, NebulaGraph loads a `StringDateFormatter` archive (ISO-8601 dates) and stores real `DATETIME`/`DATE` values (`schema.py:105-191`) -- it does not fold dates to epoch-integers. The cost is the offset-stripping pre-pass, because NebulaGraph's `DATETIME` parser rejects the archive's `+0000` offset (see Preprocessing). NebulaGraph's `DATETIME` is timezone-naive; correctness depends on all containers running `TZ=UTC`.
- **Person.email / Person.speaks are not verified as separate entities.** The composite-merged archive has no `person_email_*` / `person_speaks_*` junction files, so these are inlined joined strings and there is no separate count to check -- matching the Neo4j / ArangoDB / OrientDB adapters on this archive family.
- **Per-entity load timing is not captured.** `nebula-importer` emits running aggregate `Records{Finished, Failed, Rate}` lines but no parser-friendly per-source delimiter, so `_per_entity_seconds` stays empty and only the aggregate wall-clock is reported (`load.py:18-25`, `:104-106`). The stream loop in `_run_importer` (`load.py:258-261`) is the hook point if a future importer log format exposes per-source markers.
- **Memory monitoring covers the 9 cluster containers, not the importer or console.** `CLUSTER_CONTAINERS` is metad×3 + storaged×3 + graphd×3 (`adapters/nebulagraph/__init__.py:61-83`); the transient importer and the one-shot console are excluded, on the basis that the importer's memory is reflected in graphd/storaged peaks as data lands and the console's footprint is bounded and constant (`adapters/nebulagraph/__init__.py:52-59`). See [server-memory](../measurement/server-memory.md).
- **Cluster readiness is gated at two layers.** The compose healthchecks only confirm graphd0 is running (`health_check_indicators=[]`, `adapters/nebulagraph/__init__.py:95`); the loader's own `SHOW HOSTS` poll is the real application-layer gate for storaged readiness (`adapters/nebulagraph/__init__.py:90-99`, `load.py:159-188`). The 180 s poll deadline absorbs the console's up-to-60 s `ADD HOSTS` retry latency on cold volumes.
- **`replica_factor=1` is benchmark-shape, not HA.** Each partition is single-copy so numbers reflect engine work rather than Raft fan-out (`adapters/nebulagraph/__init__.py:147-159`); `partition_num=24` gives 8 partitions per storaged node.
- **Re-runs need a volume wipe.** The named volumes hold metad/storaged state (`docker/nebulagraph.compose.yml:324-330`); a clean re-load requires `docker compose -f docker/nebulagraph.compose.yml --profile importer down -v` before bringing the cluster back up, otherwise `CREATE SPACE IF NOT EXISTS` becomes a no-op over the previous data.
