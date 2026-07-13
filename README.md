![Graphonauts](img/graphonauts.png)

Benchmarking framework for graph databases on the LDBC SNB Interactive workload.

Diploma thesis project comparing **six graph databases** (Neo4j, Memgraph, ArangoDB,
OrientDB, Dgraph, NebulaGraph) against a **PostgreSQL relational baseline**, with a
load-only **Gremlin/TinkerGraph** adapter as an eighth engine. The same dataset and the
same 28-query catalogue run everywhere, exercised through 19 driver/OGM client packages.

The framework is a [Typer](https://typer.tiangolo.com/) CLI. Everything is invoked with
`uv run graphonauts <command> ...`:

| Command | Purpose |
|---------|---------|
| `load`      | Ingest LDBC SNB SF1 data into a database via its native bulk loader; record load time + peak server memory. |
| `verify`    | Post-load count checks against the expected SF1 cardinalities. |
| `benchmark` | Measure one `(db, client, query, mode)` tuple -- a cold run plus *N* warm runs. |
| `summarize` | Aggregate all persisted results into cross-database comparison tables. |
| `capture`   | Run each query once and persist its result rows for equivalence checking. |
| `compare`   | Compare two databases' captured result rows, query by query. |

---

## Documentation

Deep documentation lives under [`docs/`](docs/). Start with the [documentation index](docs/README.md).

| Topic | Where |
|-------|-------|
| How the codebase fits together (adapters, clients, runner, monitors, output layout) | [`docs/architecture.md`](docs/architecture.md) |
| The dataset -- LDBC SNB SF1 schema, cardinalities, CSV variants | [`docs/dataset.md`](docs/dataset.md) |
| How each engine loads the data (overview + one file per engine) | [`docs/loading/`](docs/loading/overview.md) |
| How time & memory are measured (server-time, server-memory, client-time, client-memory) | [`docs/measurement/`](docs/measurement/server-time.md) |
| The query catalogue + cross-engine support matrix | [`docs/queries.md`](docs/queries.md) |
| Cross-database data-model divergences (datetime storage, list properties, IDs, …) | [`docs/inconsistencies.md`](docs/inconsistencies.md) |
| The temporal contract and the canonical epoch-ms comparison fold | [`docs/temporal.md`](docs/temporal.md) |
---

## 1. Prerequisites

- **Docker** with **Compose v2** (`docker compose ...`). Each database runs in its own container. The framework must be able to run a short-lived **`--privileged`** helper container: before every cold benchmark run it drops the host OS page cache so cold-cache timings are honest. This works out of the box on Docker Desktop (Linux VM) and on native Linux.
- **Python ≥ 3.13**.
- **[uv](https://docs.astral.sh/uv/)** for dependency management (the repo ships a `uv.lock`).
- **~16 GB RAM** available to Docker if you run the heavier engines -- Memgraph and OrientDB set 16 GB container limits, Gremlin's in-memory graph is given a 20 GB heap, and Neo4j reserves 4 GB heap + 2 GB page cache.

---

## 2. Install

```bash
# Core CLI + shared tooling (typer, rich, docker, psutil, matplotlib)
uv sync

# Add the driver(s) for the database(s) you want to benchmark:
uv sync --extra neo4j
uv sync --extra postgres

# ...or install every driver at once
uv sync --all-extras
```

Available extras (one per engine): `postgres`, `neo4j`, `memgraph`, `arangodb`, `dgraph`, `orientdb`, `nebulagraph`, `gremlin`.

> The `orientdb` extra pulls in `aioorient`, the project author's async binary-protocol client, as an ordinary versioned PyPI dependency (`aioorient>=1.0`). No local checkout is required; `uv sync --all-extras` resolves it from PyPI like any other driver.

---

## 3. Get the data

The benchmarks run on the **LDBC SNB SF1** dataset. It is expected under `data/raw/` and
bind-mounted read-only into each container. Every adapter loads an ISO-8601
(`StringDateFormatter`) archive; the two variants differ only in how foreign keys and
multi-valued properties are laid out (see [`docs/dataset.md`](docs/dataset.md)):

```
data/raw/sf1/
├── social_network-sf1-CsvMergeForeign-StringDateFormatter/           # junction-file multi-values -> postgres, dgraph
│   ├── static/    (place, tagclass, tag, organisation)
│   └── dynamic/   (person, forum, post, comment, + edge & junction CSVs)
└── social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/  # inline merged multi-values  -> neo4j, memgraph, arangodb, orientdb, nebulagraph, gremlin
    ├── static/
    └── dynamic/
```

See [`data/raw/sf1/README.md`](data/raw/sf1/README.md) for exactly which two archives to
download from <https://ldbcouncil.org/benchmarks/snb/datasets/> and how to extract them
(the dataset payloads are git-ignored). Both are read directly with no preprocessing.

---

## 4. Quick start (Neo4j, end-to-end)

The CLI **does not** start or stop containers for you -- you bring the database up with
Docker Compose first, then run the commands against it.

```bash
# 1. Start the database container
docker compose -f docker/neo4j.compose.yml up -d

# 2. Load LDBC SNB SF1 (waits until the container is healthy, then bulk-loads)
uv run graphonauts load neo4j

# 3. (optional) Verify the loaded row counts
uv run graphonauts verify neo4j

# 4. Benchmark a query -- 1 cold run + 5 warm runs, engine-side timing
uv run graphonauts benchmark neo4j --query Q-S1 --mode server --runs 5

# 5. Aggregate results into comparison tables
uv run graphonauts summarize

# 6. Tear the container down when finished
docker compose -f docker/neo4j.compose.yml down
```

> **Ordering matters.** `load` only *waits* for an already-running container; `benchmark`
> *restarts* the container (to establish a cold cache) but does not create it. Always
> `docker compose ... up -d` before `load`/`benchmark`.

---

## 5. CLI command reference

Every command takes the database as its first positional argument. Supported databases:
`postgres`, `neo4j`, `memgraph`, `arangodb`, `orientdb`, `dgraph`, `nebulagraph`, `gremlin`.

### `load <db>`

Loads the SF1 dataset using the engine's native bulk-import strategy and records load time
+ peak server memory. No optional flags -- host/port/credentials/data-path are configured
statically per adapter to match the compose file. Writes
`results/load/<db>/<timestamp>/load.json` plus `memory.png` (and
`memory_per_container.png` for multi-container engines). See [`docs/loading/`](docs/loading/overview.md).

### `verify <db>`

Runs each adapter's count queries and compares them against `EXPECTED_COUNTS_SF1`. Exits
non-zero on any mismatch. Writes `results/verify/<db>/<timestamp>/verify.json`.

### `benchmark <db>`

Runs one benchmark tuple: a single cold measurement (after a container restart + cache
drop) followed by `--runs` warm measurements.

| Option | Default | Values | Description |
|--------|---------|--------|-------------|
| `db` (positional) | -- | one of the 8 databases | Database to benchmark. |
| `--query` | **required** | canonical id, e.g. `Q-S1` | Query to run (see [`docs/queries.md`](docs/queries.md)). |
| `--client` | adapter's `DEFAULT_CLIENT` | client slug (see [§6](#6-databases)) | Which driver/OGM to use. |
| `--mode` | `server` | `server`, `client` | `server` = engine-only time; `client` = end-to-end wall-clock. |
| `--runs` | `50` | integer ≥ 1 | Warm iterations after the single cold run. |

```bash
uv run graphonauts benchmark neo4j --query Q-S1
uv run graphonauts benchmark neo4j --client neomodel --query Q-G1 --mode client --runs 50
uv run graphonauts benchmark postgres --query Q-A3 --mode server --runs 100
```

The tuple is validated before anything starts: unknown db/query/mode, `--runs < 1`, an
unknown client for the chosen db, or a query the adapter does not implement all fail fast.
Writes `results/benchmark/<db>/<client>/<query>/<mode>/<timestamp>/benchmark.json`.

### `summarize`

Reads every persisted `benchmark.json` (latest run per `(db, client, query, mode)`), groups
by the query catalogue, prints one comparison table per query, and writes machine-readable
output.

| Option | Default | Description |
|--------|---------|-------------|
| `--mode` | `server` | Which measurement mode to summarize (`server` or `client`). |
| `--category` | all | Filter to one category: `indexed`, `sort`, `agg`, `set`, `traversal`. |
| `--query` | all | Filter to one canonical id, e.g. `Q-G4`. |
| `--db` | all | Filter to one database. |
| `--write / --no-write` | `--write` | Whether to persist `summary.json` + `summary.csv`. |

```bash
uv run graphonauts summarize                       # server mode, every query
uv run graphonauts summarize --mode client         # end-to-end wall-clock
uv run graphonauts summarize --category traversal  # one category
uv run graphonauts summarize --query Q-G4 --db neo4j
```

Writes `results/summary/<mode>/<timestamp>/summary.{json,csv}`.

### `capture <db>` and `compare <db_a> <db_b>`

These validate cross-engine **correctness** rather than performance. `capture` runs each
query once and persists its result rows; `compare` folds two engines' captured rows onto a
canonical form (order-insensitive, with temporals normalised to epoch-ms UTC -- see
[`docs/temporal.md`](docs/temporal.md)) and reports whether they match, query by query.

| Command | Key options |
|---------|-------------|
| `capture <db>` | `--client <slug>`, `--query <id>` (omit to capture all), `--timeout <s>` (default `120`, async only; a query exceeding it is recorded as a limitation) |
| `compare <db_a> <db_b>` | `--query <id>` (omit for all captured), `--client-a <slug>`, `--client-b <slug>` |

```bash
uv run graphonauts capture postgres
uv run graphonauts capture neo4j
uv run graphonauts compare postgres neo4j          # do they return identical data?
```

---

## 6. Databases

Each engine has its own `docker/<db>.compose.yml`. Bring it up with
`docker compose -f docker/<db>.compose.yml up -d` and down with `... down`.

| Database | Compose file | Host ports | Credentials | Default client -> all clients |
|----------|--------------|-----------|-------------|------------------------------|
| **postgres** | `postgres.compose.yml` | `5433` -> 5432 | `graphonaut` / `password` (db `graphonaut`) | `asyncpg` |
| **neo4j** | `neo4j.compose.yml` | `7474` (HTTP), `7687` (Bolt) | `neo4j` / `password` | `neo4j_async` -> `neo4j_async`, `neo4j_sync`, `neomodel` |
| **memgraph** | `memgraph.compose.yml` | `7688` -> 7687 (Bolt) | `neo4j` / `password` | `neo4j_async` -> `neo4j_async`, `pymgclient`, `gqlalchemy` |
| **arangodb** | `arangodb.compose.yml` | `8529` (HTTP/UI) | `root` / `password` | `python_arango_async` -> `python_arango_async`, `python_arango_async_pydantic`, `python_arango` |
| **orientdb** | `orientdb.compose.yml` | `2424` (binary), `2480` (Studio/REST) | `root` / `rootpw` | `aioorient` -> `aioorient`, `aiohttp_rest`, `aioorient_ogm`, `pyorientdb` |
| **dgraph** | `dgraph.compose.yml` | `8080` (HTTP), `9080` (gRPC); zero on `5080`/`6080` | -- (no auth) | `pydgraph_async` -> `pydgraph_async`, `pydgraph_sync` |
| **nebulagraph** | `nebulagraph.compose.yml` | `9669` (graphd) | `root` / `nebula` | `nebula3_wrapped_async` -> `nebula3_wrapped_async`, `nebula3_sync` |
| **gremlin** | `gremlin.compose.yml` | `8182` (WebSocket) | -- (no auth) | `gremlin_python_wrapped_async` (load-only) |

`5433` (Postgres) and `7688` (Memgraph) are deliberately non-default host ports so they
don't clash with a locally installed Postgres/Neo4j.

**Multi-container and special cases:**

- **dgraph** runs a `zero` coordinator plus an `alpha` query server. Start with `up -d`, then run `load dgraph`; the `alpha` tier is profile-gated and can be brought up explicitly with `docker compose -f docker/dgraph.compose.yml --profile runtime up -d`.
- **nebulagraph** is a 9-container cluster (3× `metad`, 3× `storaged`, 3× `graphd`, plus a `console` sidecar that auto-runs `ADD HOSTS` and a profile-gated importer). Only `graphd0` (`9669`) is published to the host.
- **gremlin** holds an in-memory TinkerGraph with **no persistence** -- re-run `uv run graphonauts load gremlin` after any container restart. Neither `benchmark` nor `verify` is wired for Gremlin (verify's count sweep OOM-kills the in-memory graph) -- Gremlin is **load-only**; the per-step counts printed by `load` are its validation gate.

See [`docs/architecture.md`](docs/architecture.md) for the adapter/client structure and
[`docs/loading/`](docs/loading/overview.md) for per-engine load internals.

---

## 7. Query catalogue

**28 read queries in 5 categories**, defined once in `src/graphonauts/base/queries.py` and
bound to each engine's native dialect in its adapter. Parameter values are SF1-locked. Use
the canonical id with `benchmark --query` / `summarize --query`, and the category name with
`summarize --category`.

| Category | Ids | Probes |
|----------|-----|--------|
| `indexed` | Q-S1 -- Q-S6 | point / range / prefix lookups; index-vs-scan |
| `sort` | Q-M1 -- Q-M3 | top-N sort cost, DISTINCT |
| `agg` | Q-A1 -- Q-A7 | COUNT / MAX / GROUP BY / HAVING |
| `set` | Q-T1 -- Q-T3 | INTERSECT / UNION / anti-join |
| `traversal` | Q-G1 -- Q-G9 | 2--3 hop patterns, shortest path, optional / recursive |

**Support gaps** (the CLI rejects unsupported `(db, query)` pairs with an explanatory
error): **Dgraph** does not implement **`Q-S4`** (non-indexed prefix scan) or **`Q-M2`**
(non-indexed sort). Every other engine implements the full 28.

The full per-query semantics, canonical parameters, and the cross-engine
support/verification matrix live in [`docs/queries.md`](docs/queries.md).

---

## 8. Measuring time and memory

Every benchmark runs **1 cold run** (immediately after a container restart and a host-cache
drop) followed by **`--runs` warm runs** (steady state). `--mode` selects *what* is timed and
which side's memory is sampled:

- **`--mode server`** -- the engine's own reported execution time (isolating the database from
  driver/network overhead) + server-container memory.
- **`--mode client`** -- end-to-end wall-clock around the full call (driver, wire, result
  deserialization) + the client process's memory.

Server-time extraction differs per engine (native timing where available, wall-clock proxy
otherwise -- Memgraph on current releases and OrientDB have no reliable server-reported timing
field). Server memory is sampled from Docker stats and cache-adjusted; client memory is the
Python process RSS via `psutil`. Warm runs are summarized as **mean, median, p95, stdev, min,
max**.

The exact per-database mechanisms, units, and caveats are documented in
[`docs/measurement/`](docs/measurement/server-time.md):
[server-time](docs/measurement/server-time.md) ·
[server-memory](docs/measurement/server-memory.md) ·
[client-time](docs/measurement/client-time.md) ·
[client-memory](docs/measurement/client-memory.md).

---

## 9. Results and output

All artifacts land under `results/`, one subfolder per command:

```
results/
├── load/<db>/<timestamp>/
│   ├── load.json          # LoadResult: total_time_s, memory baseline/peak/usage, per-entity times
│   └── memory.png         # (+ memory_per_container.png for dgraph / nebulagraph)
├── verify/<db>/<timestamp>/verify.json
├── benchmark/<db>/<client>/<query>/<mode>/<timestamp>/benchmark.json
├── summary/<mode>/<timestamp>/summary.{json,csv}
├── capture/<db>/<client>/<query>/<timestamp>/result.json
└── compare/<a>-vs-<b>/<timestamp>/compare.json
```

A `benchmark.json` (one `BenchmarkResult`) contains `database`, `client_name`, `query_id`,
`mode`, `api_style`, `params`, the `cold` run metric, the list of `warm` run metrics, and the
`summary` stats dict. `summarize`'s `summary.csv` columns are:

```
db, client, query_id, category, mode, cold_s, mean_s, median_s, p95_s, stdev_s, min_s, max_s, peak_mb
```

See [`docs/architecture.md`](docs/architecture.md) for the full result-object model.

---

## 10. Running a full sweep

Benchmark every query on one database, then summarize it:

```bash
DB=neo4j
docker compose -f docker/$DB.compose.yml up -d
uv run graphonauts load $DB
for q in Q-S1 Q-S2 Q-S3 Q-S4 Q-S5 Q-S6 \
         Q-M1 Q-M2 Q-M3 \
         Q-A1 Q-A2 Q-A3 Q-A4 Q-A5 Q-A6 Q-A7 \
         Q-T1 Q-T2 Q-T3 \
         Q-G1 Q-G2 Q-G3 Q-G4 Q-G5 Q-G6 Q-G7 Q-G8 Q-G9; do
  uv run graphonauts benchmark "$DB" --query "$q" --mode server --runs 50 \
    || echo "skipped $q (unsupported on $DB)"
done
uv run graphonauts summarize --db "$DB"
docker compose -f docker/$DB.compose.yml down
```

Repeat per database (each cold run restarts the container, so run one database at a time).
Gremlin is load-only -- exclude it from benchmark and verify sweeps.

---

## 11. Troubleshooting

- **"Container did not become healthy within Ns"** -- the container isn't up or is still booting. Confirm with `docker compose -f docker/<db>.compose.yml ps` and `docker logs <db>-graphonaut`. Neo4j and OrientDB allow up to 180 s.
- **Cold-run cache drop fails / permission denied** -- the framework runs a `--privileged` Alpine helper to drop the host page cache. Ensure Docker can run privileged containers (default on Docker Desktop and native Linux).
- **`benchmark` fails with "not supported on \<db\>/\<client\>"** -- that query isn't implemented for the engine (see the support gaps in [§7](#7-query-catalogue)); pick another query or database.
- **Gremlin returns empty results after a restart** -- its graph is in-memory; re-run `uv run graphonauts load gremlin`.
- **Dgraph query server unreachable** -- bring the `alpha` tier up: `docker compose -f docker/dgraph.compose.yml --profile runtime up -d`.
