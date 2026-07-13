# Architecture

Graphonauts benchmarks the LDBC SNB Interactive v1 workload across eight databases through one Typer CLI. The codebase is organised around two axes of pluggability: an *adapter per database* (`src/graphonauts/adapters/<db>/`) and a *client per driver* inside each adapter (one subpackage per Python driver). A small dynamic-discovery layer (`src/graphonauts/commands/_common.py`) turns "add a database" or "add a driver" into a registry edit rather than a code change in every command. A benchmark runner then measures one `(db, client, query, mode)` tuple at a time across a cold/warm × server/client × async/sync matrix, and persists every result as JSON under a discovery-friendly `results/` tree. This document is the mental model of that structure; it does not restate methodology details owned by sibling docs.

## Scope

This doc owns: repo layout, the adapter/client pattern and discovery contract, the runner matrix, the utility monitors (one line each), and the `results/` output hierarchy. For adjacent topics, follow the links:

- How each monitor computes its numbers: [server-time](measurement/server-time.md), [server-memory](measurement/server-memory.md), [client-time](measurement/client-time.md), [client-memory](measurement/client-memory.md).
- Per-database load internals: [loading overview](loading/overview.md) and the per-DB pages under `loading/`.
- Dataset schema and cardinalities: [dataset](dataset.md).
- Temporal handling: [temporal](temporal.md). Cross-engine index asymmetries: [inconsistencies](inconsistencies.md). Query catalog: [queries](queries.md).
- Project hub: [README](../README.md); docs index: [docs/README](README.md).

## Repository layout

```
src/graphonauts/
├── cli.py                 Typer app; wires the six subcommands
├── commands/              CLI command implementations + the DB registry
│   ├── __init__.py        DB_MODULES, PROJECT_ROOT, RESULTS_PATH
│   ├── _common.py         dynamic adapter/client/loader/query discovery
│   ├── load.py  verify.py  benchmark.py  summarize.py  capture.py  compare.py
├── base/                  database-agnostic core types
│   ├── config.py          DatabaseConfig dataclass
│   ├── client.py          BaseClientAsync / BaseClientSync protocols
│   ├── results.py         LoadResult / VerifyResult / BenchmarkResult / RunMetric
│   ├── ldbc_snb.py        schema labels, temporal columns, SF1 expected counts
│   ├── queries.py         Query / NativeQuery / QUERY_CATALOG / CATEGORIES
│   └── compare.py temporal.py verify.py
├── runner/                benchmark orchestration (the measurement matrix)
├── utils/                 monitors, container lifecycle, terminal printer
└── adapters/<db>/         one package per database (see below)
results/                   all command output (load/verify/benchmark/summary/capture/compare)
docker/<db>.compose.yml    per-DB compose files
data/raw/                  extracted SF1 archives (downloaded by the user)
```

`commands/__init__.py` defines the single root used everywhere: `RESULTS_PATH = PROJECT_ROOT / "results"` (`commands/__init__.py:17-23`). Every command writes one subfolder beneath it -- `load/ verify/ benchmark/ summary/ capture/ compare/` -- so timing/memory metrics ("how fast") and captured rows ("did the engines return the same data") sit side by side in one place (`commands/capture.py:1-9`).

## The CLI surface

`cli.py` builds a single Typer app and registers six commands (`cli.py:36-41`):

| Command | Granularity | What it does | Persists to |
|---|---|---|---|
| `load <db>` | per-DB | native bulk ETL of SF1 into the container | `results/load/<db>/<ts>/` |
| `verify <db>` | per-DB | count checks vs `EXPECTED_COUNTS_SF1` | `results/verify/<db>/<ts>/` |
| `benchmark <db>` | per `(db, client, query, mode)` | one cold + N warm measurements | `results/benchmark/<db>/<client>/<query>/<mode>/<ts>/` |
| `summarize` | cross-DB | aggregate persisted results into tables | `results/summary/<mode>/<ts>/` |
| `capture <db>` | per-DB (a client) | persist the rows a query returns | `results/capture/<db>/<client>/<query>/<ts>/` |
| `compare <db_a> <db_b>` | cross-DB | check two captures returned the same data | `results/compare/<a>-vs-<b>/<ts>/` |

`load` and `verify` operate on the *database* and never take a `--client` flag, because every client of a DB connects to the same loaded instance (`commands/load.py:1-6`). `benchmark`, `capture`, and `compare` take `--client` (or `--client-a` / `--client-b`) to select a driver; omitting it falls back to the adapter's `DEFAULT_CLIENT` (`commands/benchmark.py:143-148`, `commands/compare.py:51-66`).

## The database registry

`DB_MODULES` maps a short DB name to its adapter package (`commands/__init__.py::DB_MODULES`). It is the single place a new database registers; the discovery machinery in `_common.py` keys off it. The eight registered databases:

`postgres`, `neo4j`, `memgraph`, `arangodb`, `dgraph`, `orientdb`, `nebulagraph`, `gremlin`.

## The adapter-per-DB / client-per-driver pattern

Each `adapters/<db>/` package is laid out so per-DB concerns and per-client concerns are physically separated:

```
adapters/<db>/
├── __init__.py       exposes: config (DatabaseConfig), CLIENTS, DEFAULT_CLIENT, CSV_VARIANT
├── load.py           per-DB loader (a *Loader class)
├── verify.py         per-DB VERIFY_QUERIES list
├── server_timer.py   per-DB *ServerTimer (engine-level timing, shared across clients)
├── _shared/          per-DB schema.py (+ csv_specs, importer_config where needed)
└── <slug>/           one subpackage per driver client
    ├── client.py     the *Client class, with an api_style ClassVar
    ├── queries.py    QUERIES: dict[canonical_id -> NativeQuery]
    └── models.py     present only for OGM tiers (StructuredNode / pydantic / etc.)
```

The rationale for placing `load.py`, `verify.py`, and `server_timer.py` at the *DB* level (not the client level): the loaded dataset and the engine-level timing mechanism are properties of the engine, not of which Python driver issued a query. An OGM tier sits atop the same raw driver and surfaces the same engine response object, so the server timer is discovered per-DB (`commands/_common.py::get_server_timer`). Per-client concerns -- the native query syntax and the driver surface -- live under each `<slug>/`.

### Clients per database

Confirmed by listing `adapters/*/` and reading each `__init__.py` `CLIENTS` registry:

| DB | Client slugs (subpackages) | Default | OGM tier |
|---|---|---|---|
| `postgres` | `asyncpg` | `asyncpg` | -- |
| `neo4j` | `neo4j_async`, `neo4j_sync`, `neomodel` | `neo4j_async` | `neomodel` (`models.py`) |
| `memgraph` | `neo4j_async`, `pymgclient`, `gqlalchemy` | `neo4j_async` | `gqlalchemy` (`models.py`) |
| `arangodb` | `python_arango_async`, `python_arango`, `python_arango_async_pydantic` | `python_arango_async` | `python_arango_async_pydantic` (`models.py`) |
| `dgraph` | `pydgraph_async`, `pydgraph_sync` | `pydgraph_async` | -- |
| `orientdb` | `aioorient`, `aiohttp_rest`, `aioorient_ogm`, `pyorientdb` | `aioorient` | `aioorient_ogm` (`models.py`) |
| `nebulagraph` | `nebula3_wrapped_async`, `nebula3_sync` | `nebula3_wrapped_async` | -- |
| `gremlin` | `gremlin_python_wrapped_async` | `gremlin_python_wrapped_async` | -- |

Nineteen client subpackages over eight databases (NebulaGraph has two: `nebula3_wrapped_async` and `nebula3_sync`).

`gremlin` is **load-only**: its package has no `verify.py` and no `server_timer.py`, and its single client subpackage contains only `client.py` (no `queries.py`, no OGM). `verify` explicitly refuses it -- the in-memory TinkerGraph OOM-kills the container under the count sweep, so the per-step counts printed by `load gremlin` are the substitute gate (`commands/verify.py:28-34,113-118`).

Slugs are public identifiers: they appear on the CLI (`--client neomodel`), in persisted `BenchmarkResult` JSON, and in the result path. Renaming one is a breaking change to persisted benchmarks.

### The adapter package's public surface

Each `adapters/<db>/__init__.py` exposes:

- `config: DatabaseConfig` -- how to bring the container up, restart it, and health-check it (`base/config.py::DatabaseConfig`). Single-container DBs set `container_name` to a string; distributed DBs set it to a list.
- `CLIENTS: dict[str, str]` -- slug -> importable module path of that client's `client.py`.
- `DEFAULT_CLIENT: str` -- the slug used when `--client` is omitted.
- `CSV_VARIANT: str` -- which LDBC SNB archive variant this DB loads (foreign-key/multi-value layout; see [dataset](dataset.md)).

### Sync stays sync, async stays async

`base/client.py` defines two `@runtime_checkable` protocols rather than a unifying wrapper: `BaseClientAsync` (`connect`, `areconnect`, `aexecute`, `afetch`, `aclose`) and `BaseClientSync` (`connect`, `reconnect`, `execute`, `fetch`, `close`) (`base/client.py:26-78`). `connect()` is intentionally synchronous on both because driver construction performs no network I/O -- connection setup is deferred to the first awaited/called operation (`base/client.py:29-37`).

Each `*Client` class declares an `api_style` ClassVar (`"sync"` or `"async"`); the runner dispatches on `type(client).api_style` (`runner/dispatch.py:52,75-130`). NebulaGraph's `nebula3_wrapped_async` declares `api_style = "async"` even though its underlying library is sync -- the `to_thread` wrapping is internal to the client, so its public surface is async.

### Native query shapes: string vs OGM callable

A `NativeQuery.query` holds one of two shapes (`base/queries.py:84-116`): a native query string in the adapter's syntax (SQL, Cypher, AQL, DQL, OrientDB SQL, nGQL) that binds `Query.params` by name, or a `QueryCallable` taking `(client, **params)` used by OGM tiers whose API is Python expressions rather than strings. The single dispatch on `isinstance(native_query.query, str)` lives in `runner/execute.py` and is shared by both the benchmark runners (which discard the rows) and `capture` (which keeps them) (`runner/execute.py:1-48`).

## The discovery contract

`commands/_common.py` is the reflection layer that turns registry entries into live objects. Nothing else imports adapter modules by hand.

| Function | Resolves | Convention / source |
|---|---|---|
| `load_adapter(db)` | the adapter package | `importlib.import_module(DB_MODULES[db])` (`_common.py:20-31`) |
| `get_config(db)` | `adapter.config` | attribute lookup (`_common.py:34-36`) |
| `get_client(db, slug=None)` | an instantiated `*Client` | import `CLIENTS[slug or DEFAULT_CLIENT]`; return the single class ending in `Client` and not starting with `Base` (`_common.py::get_client`) |
| `get_loader(db, client)` | an instantiated `*Loader` | scan `<adapter>.load` for a class ending in `Loader`, not starting with `Base` (`_common.py::get_loader`) |
| `get_verify_queries(db)` | `VERIFY_QUERIES` list | from `<adapter>.verify` (`_common.py::get_verify_queries`) |
| `get_queries(db, slug=None)` | `QUERIES` dict | swap the client module's trailing name to `queries` and read `QUERIES` (`_common.py::get_queries`) |
| `get_server_timer(db)` | an instantiated `*ServerTimer` | scan `<adapter>.server_timer` for a class ending in `ServerTimer`, not a base class (`_common.py::get_server_timer`) |

The naming-convention scan (a class whose name ends in a known suffix and is not a `Base*`) is what lets each adapter drop in one client, one loader, one server timer without a per-class registration step. `get_queries` derives the queries module from the client module path by replacing the trailing `client` with `queries`, because `queries.py` lives alongside `client.py` in the same subpackage (`_common.py:113-116`).

`timestamp()` returns `YYYY-MM-DD_HH-MM-SS`, shared by load/verify/benchmark/capture so a session's records sort chronologically and lexical ordering equals chronological ordering (`_common.py::timestamp`; used for "latest run" selection in `summarize._latest_results` and `compare._latest_capture`).

## The benchmark runner and the measurement matrix

`runner.dispatch.run_benchmark` is the single entry point the `benchmark` command calls (`runner/dispatch.py:35`). It runs the discovery wiring (config, client, canonical query, native query, server timer, container manager, server-memory monitor factory), then narrows to one of four inner runners on two independent axes.

**Axis 1 -- mode** (`--mode`, default `server`, validated in `commands/benchmark.py:33,41`):

- `server` -- engine-only execution time from the per-DB `*ServerTimer`. Populates the `server_memory_*` fields; leaves `client_memory_*` as `None`.
- `client` -- end-to-end wall-clock (driver overhead + wire transit + result hydration) from a `TimeMonitor` around the client call. Populates `client_memory_*`; leaves `server_memory_*` as `None`.

Each mode measures exactly what its name promises; the mode is recorded on `BenchmarkResult.mode` so a reader knows which side is meaningful without inspecting which fields are null (`base/results.py:122-131`).

**Axis 2 -- api_style** (`type(client).api_style`): async clients go straight through the async runner; sync clients run through the sync sibling via `asyncio.to_thread`, so the Typer command stays a single async entrypoint while the sync runner bodies remain straight-line synchronous with no inner event loop (`runner/dispatch.py:75-130`).

The four runner modules:

| | server mode | client mode |
|---|---|---|
| **async** | `runner/server_mode_async.py` | `runner/client_mode_async.py` |
| **sync** | `runner/server_mode_sync.py` | `runner/client_mode_sync.py` |

**Axis 3 -- cold vs warm** is not a dispatch axis but a phase structure shared by every runner. The four mode files are thin wrappers (each ~50-60 lines) that configure a small `measure_once` closure and hand it to the shared engine `runner/_engine.py` (`runner/_engine.py::run_async` for async clients, `runner/_engine.py::run_sync` for sync); the engine runs the identical skeleton. Each run does, in order:

1. **Cold prep** -- `runner.cold.prepare_cold_*` restarts the container via `ContainerManager.restart_and_wait` (which drops the engine's caches, waits for the readiness indicators, and drops the host OS page cache via a privileged Alpine sidecar) and then reconnects the client (`runner/cold.py:1-52`).
2. **Cold window** -- a fresh memory monitor wraps a single measurement -> `RunMetric(run_index=0, ...)` (`runner/_engine.py::_cold_metric`).
3. **Warm window** -- a second monitor wraps `runs` back-to-back measurements -> `RunMetric(run_index=1..runs)`.
4. **Persist + plot** -- the shared engine assembles and saves `benchmark.json` (`runner/_engine.py::_assemble_result`), then renders the cold window's memory timeline as `memory.png` (server mode) or `client_memory.png` (client mode); multi-container DBs also get `memory_per_container.png` (`runner/_engine.py::plot_server`, `runner/_engine.py::plot_client`).

Cold and warm each get a *fresh* monitor (the engine calls the `make_monitor` factory once per phase, never reusing an instance) so a warm `.start()` cannot overwrite the cold phase's baseline/peak/usage before it is snapshotted (`runner/dispatch.py:66-73`, `runner/_engine.py::run_async`). Cold is measured once because it captures worst-case first-contact latency; warm is measured `runs` times because it is steady state. Every warm `RunMetric` carries the *same* warm-window memory values -- per-run memory sampling at sub-millisecond granularity would dominate timing, so one honest warm number is stored with the per-iteration variance preserved in the timing summary (`base/results.py:106-113`, `runner/_engine.py::_apply_warm_memory`).

`runner.stats.compute_summary` reduces the warm `elapsed_s` list to six fields -- `mean`, `median`, `p95`, `stdev`, `min`, `max` -- using only the standard-library `statistics` module (no NumPy). p95 is `statistics.quantiles(..., n=20)[18]`; single-sample input reports that sample as mean/median/p95/min/max with stdev `0.0`; empty input returns all zeros (`runner/stats.py:30-49`). `--runs` defaults to 50 (`commands/benchmark.py:148`).

The shared engine wraps its measurement body in `try/finally` guaranteeing `aclose()`/`close()`, so aiohttp-backed drivers (`python-arango-async`, the OrientDB REST adapter) do not leak their `ClientSession`/`TCPConnector` if a timer or the save step raises (`runner/_engine.py::run_async`, `runner/_engine.py::run_sync`).

## Utility monitors and container lifecycle (`utils/`)

`utils/__init__.py` forces the Matplotlib `Agg` backend before any monitor imports `pyplot`, because the sync runner drives `plot()` from a worker thread and the default macOS backend refuses off-main-thread Figure construction (`utils/__init__.py:1-17`). One line each:

- `TimeMonitor` (`utils/time_monitor.py`) -- wall-clock timer on `time.perf_counter()` (monotonic, sub-microsecond, includes I/O wait); brackets each client-mode call. See [client-time](measurement/client-time.md).
- `ServerMemoryMonitor` (`utils/server_memory_monitor.py`) -- samples a single container's cache-adjusted memory from the Docker stats stream in a daemon thread; tracks baseline/peak/usage. See [server-memory](measurement/server-memory.md).
- `MultiServerMemoryMonitor` (`utils/multi_server_memory_monitor.py`) -- same interface but polls several containers in parallel and sums them, for distributed DBs (Dgraph zero+alpha, NebulaGraph's multi-node cluster). See [server-memory](measurement/server-memory.md).
- `ClientMemoryMonitor` (`utils/client_memory_monitor.py`) -- polls the Python process RSS via `psutil` in a daemon thread; the client-side counterpart used to capture OGM hydration and row-materialisation cost. See [client-memory](measurement/client-memory.md).
- `ContainerManager` (`utils/container_manager.py`) -- Docker-compose container lifecycle: `up`/`down`, health-check log polling, `restart_and_wait` (restart -> wait healthy -> drop host page cache). Kept distinct from the measurement monitors so lifecycle concerns stay separate from what is recorded (`utils/container_manager.py:1-29`).
- `printer` (`utils/printer.py`) -- a stateless `rich`-backed set of terminal verbs (`header`, `info`, `key_value`, `task_start`/`task_done`, `table`) so all user-facing output shares one visual language.

The three memory monitors share the same public surface (`start`/`stop`, `baseline_mb`, `peak_mb`, `memory_usage_mb`, `data_points`) so the runner and loader pick one purely by `isinstance` on `config.container_name` (str -> single, list -> multi) (`runner/dispatch.py:71-73`, `commands/load.py:56-60`).

## Result types (`base/results.py`)

Three dataclasses define the on-disk shape every measurement-producing command writes, so downstream tooling can read historical runs without re-executing them (`base/results.py:1-28`):

- `LoadResult` -> `load.json`: total time and server memory baseline/peak/usage, plus an optional per-entity breakdown.
- `VerifyResult` (of `VerifyEntry`) -> `verify.json`: per-entity expected/actual/ok plus an aggregate `all_ok`.
- `BenchmarkResult` -> `benchmark.json`: one `(database, client_name, query_id, mode, api_style, params)` tuple with a nested `cold: RunMetric` and `warm: list[RunMetric]`, plus the `summary` dict. `params` is a frozen snapshot of the canonical query's params so the persisted run stays interpretable even if the catalog is recalibrated later (`base/results.py:203-213`).

`RunMetric` stores, per side (server and client), a `*_baseline_mb`, `*_peak_mb`, and `*_usage_mb` (peak − baseline). Only one side is populated per mode; the other stays `None` (`base/results.py:93-163`).

## The `results/` output hierarchy

One root, one subfolder per command, each timestamped:

```
results/
├── load/<db>/<timestamp>/                                     load.json, memory.png [, memory_per_container.png]
├── verify/<db>/<timestamp>/                                   verify.json
├── benchmark/<db>/<client>/<query_id>/<mode>/<timestamp>/     benchmark.json, memory.png | client_memory.png
├── summary/<mode>/<timestamp>/                                summary.json, summary.csv
├── capture/<db>/<client>/<query>/<timestamp>/                 result.json
└── compare/<a>-vs-<b>/<timestamp>/                            compare.json
```

The per-client segment in `benchmark/` is load-bearing: the same canonical query is measured under multiple drivers of one DB (raw sync, raw async, OGM tiers), and collapsing them into one directory would overwrite a sibling adapter's results (`base/results.py:166-178`). Example on disk: `results/benchmark/neo4j/neo4j_async/Q-G2/client/2026-07-01_13-43-01/benchmark.json`.

`summarize` is a pure reader: it globs `benchmark/<db>/*/<query>/<mode>/*/benchmark.json`, keeps the lexicographically greatest timestamp per `(db, client, query)` as the latest run, groups by the shared `QUERY_CATALOG`, and writes `summary.json` + `summary.csv` under `summary/<mode>/<timestamp>/`. It never imports an adapter or touches a database, so it runs even when a given engine's driver is not installed (`commands/summarize.py:1-12,68-127`).

`capture` runs each implemented query once against a live loaded engine and serialises the rows to `capture/<db>/<client>/<query>/<timestamp>/result.json` (no cold/warm methodology -- one fetch per query snapshots the result) (`commands/capture.py:1-17,52-77`). `compare` reads the two latest captures for two databases offline and judges equivalence via `base.compare.compare_results` (column set, row count, order-insensitive multiset of normalised rows), writing the structured diff to `compare/<a>-vs-<b>/<timestamp>/compare.json` (`commands/compare.py:1-15,84-135`). This is the correctness axis the performance benchmark deliberately omits.

## Loading and index setup (pointers)

Loading is per-database via each engine's native bulk-import tool, and indices are created once as part of the loaded dataset (never per-query setup/teardown) (`commands/load.py:1-16`). The engines reach "indexed property" through very different DDL primitives, and the resulting index sets are not fully symmetric across engines -- details and the fairness implications are owned by [inconsistencies](inconsistencies.md) and the per-DB [loading](loading/overview.md) pages, not restated here.
