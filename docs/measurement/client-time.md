# Client-side time measurement

Client-side time is the end-to-end wall-clock latency a real Python application experiences when it issues a query through the driver: the interval that begins just before the driver call and ends when the call returns and its result has been fully received by the runner. It is measured with a `time.perf_counter()`-based timer (`TimeMonitor`) wrapped tightly around a single query dispatch, and it includes driver overhead, wire transit, result deserialisation, and -- where the query is an OGM callable -- object hydration. Each benchmark records one cold measurement (the first query after a container restart) plus `runs` warm measurements, and reduces the warm window to a six-field summary.

## Scope

This doc owns the client-side timing mechanism only: the `TimeMonitor` clock, the choice of `perf_counter`, the cold-vs-warm phasing in the client-mode runners, and the warm summary statistics.

- Engine-reported (server-side) query time is owned by [server-time.md](server-time.md).
- Client-side memory measurement (`ClientMemoryMonitor`, cold/warm peak/baseline/usage) is owned by [client-memory.md](client-memory.md).
- Server-side memory is owned by [server-memory.md](server-memory.md).
- How the cold container restart and cache drop work is described in the runner overview; see [architecture.md](../architecture.md).

## The clock: `TimeMonitor`

`TimeMonitor` (`src/graphonauts/utils/time_monitor.py`) is a context-manager wall-clock timer built on `time.perf_counter()`. It records a start timestamp on `start()` (`time_monitor.py::start`) and an end timestamp on `stop()` (`time_monitor.py::stop`), and exposes the interval through `elapsed_time_s` (`time_monitor.py::elapsed_time_s`), expressed in **seconds** as a float.

Three usage patterns are supported (`time_monitor.py:41-48`):

- **Context manager**: `__enter__` calls `start()` and `__exit__` calls `stop()` (`time_monitor.py::__enter__`, `time_monitor.py::__exit__`).
- **Explicit `start()` / `stop()`**: the pattern the runners actually use around each query call.
- **Live elapsed time**: reading `elapsed_time_s` before `stop()` returns the running interval `perf_counter() - start`.

`_get_elapsed_time` (`time_monitor.py::_get_elapsed_time`) returns `0.0` if the timer never started, the live interval if it started but has not stopped, and the frozen `end - start` interval once stopped.

### Why `perf_counter`

The module docstring (`time_monitor.py:1-29`) states three deliberate reasons for `perf_counter` over alternatives:

| Property | `perf_counter` behaviour | Why it matters here |
| --- | --- | --- |
| Monotonicity | Never goes backwards even under NTP/system-clock adjustment, unlike `time.time()` (`time_monitor.py:7-10`) | Prevents negative or inflated elapsed readings if the clock is stepped mid-run |
| Resolution | Highest available; sub-microsecond on modern hardware, far finer than the ms--s scale of these queries (`time_monitor.py:12-17`) | No precision lost even for very fast queries |
| Includes sleep / I/O wait | Counts time spent waiting on I/O, unlike `time.process_time()` (`time_monitor.py:19-22`) | Query latency is dominated by network round-trips and disk I/O; wall-clock, not CPU time, is the correct metric |

Note that including I/O wait is a deliberate goal: this is end-to-end latency, not CPU time.

## What the interval includes

The client-mode runners are thin wrappers over the shared engine; each defines a small `measure_once` closure that brackets the timer as tightly as possible around one query dispatch. In the async wrapper (`src/graphonauts/runner/client_mode_async.py`) the bracket is `tm.start()` / `await afetch_rows(...)` / `tm.stop()` (`client_mode_async.py::run_client_mode_async`), and the engine calls that closure once for the cold window and once per warm iteration. The sync wrapper (`src/graphonauts/runner/client_mode_sync.py`) mirrors this exactly with `fetch_rows_sync` (`client_mode_sync.py::run_client_mode_sync`).

Because the timer wraps the whole dispatch, the measured interval covers everything the driver call does. Per the async wrapper's module docstring, this is "what a real Python application experiences" (`client_mode_async.py:1-15`) and comprises **driver overhead, wire transit, and result hydration** (`client_mode_async.py:1-15`).

The shared dispatch (`afetch_rows` in async, `fetch_rows_sync` in sync, in `src/graphonauts/runner/execute.py`) runs the native query and **discards the rows** -- only timing is needed (`execute.py::afetch_rows`, `execute.py::fetch_rows_sync`). It routes by query form: a string query goes through `client.afetch` / `client.fetch`, and a callable (OGM) query is invoked with the client and canonical params. For OGM callables, object hydration therefore falls inside the timed interval (`client_mode_async.py:1-15`).

## Cold vs warm phasing

Both runners follow the same shape: cold prep, one cold measurement, then `runs` warm measurements.

### Cold prep (untimed)

Before any measurement, `prepare_cold_async` / `prepare_cold_sync` (`src/graphonauts/runner/cold.py`) run two steps: restart the container with a page-cache drop via `ContainerManager.restart_and_wait`, then reconnect the client (`cold.py:36-39`, `cold.py:42-52`). Reconnecting outside the timed window is deliberate -- the module docstring notes that skipping it would either break the first measurement on a stale socket or "fold reconnection cost into the cold timing" (`cold.py:18-22`). Neither the restart nor the reconnect is inside any `TimeMonitor` bracket.

### Cold measurement (one query)

The cold phase times exactly one query: the shared engine calls `measure_once` once, inside a fresh memory monitor (`runner/_engine.py::run_async`). Its `elapsed_s` is stored on a `RunMetric` with `run_index=0` (`runner/_engine.py::_cold_metric`). Because it is the first query against a freshly restarted engine and a freshly reconnected client, this measurement includes cold-cache engine work on the server side and, on the client side, driver-buffer allocation, row deserialisation, and OGM hydration where applicable (`client_mode_async.py:1-15`).

### Warm measurements (N queries)

The warm phase calls `measure_once` inside a `for i in range(1, runs + 1)` loop, appending a `RunMetric` (`run_index=i`, `elapsed_s`) per run (`runner/_engine.py::run_async`); since each `measure_once` call constructs its own `TimeMonitor`, the timer is fresh per iteration. Each warm call reuses the already-connected client against the now-warm engine, so warm latency reflects steady-state query cost rather than first-touch overhead.

`runs` is supplied by the CLI's `--runs` option, which defaults to **50** (`src/graphonauts/commands/benchmark.py:148`) and is validated to be `>= 1` (`commands/benchmark.py:43-44`).

| Phase | Query count | `run_index` | Preceding step | Timer scope |
| --- | --- | --- | --- | --- |
| Cold | 1 | `0` | Container restart + cache drop + client reconnect | One `TimeMonitor` around the single call |
| Warm | `runs` (default 50) | `1 … runs` | Same connection reused, engine now warm | One `TimeMonitor` per iteration |

## Warm summary statistics

After the warm loop closes, the shared engine passes the list of warm `elapsed_s` values to `compute_summary` (`runner/_engine.py::_assemble_result`), defined in `src/graphonauts/runner/stats.py`. It returns six fields, all in seconds (`stats.py:42-49`):

| Field | Source | Notes |
| --- | --- | --- |
| `mean` | `statistics.mean` | Arithmetic mean of the warm window |
| `median` | `statistics.median` | Central-tendency anchor |
| `p95` | `statistics.quantiles(sorted, n=20)[18]` | 95th percentile; tail without a distributional assumption (`stats.py:38-41`) |
| `stdev` | `statistics.stdev` | Sample standard deviation (spread) |
| `min` | `sorted_values[0]` | Range floor |
| `max` | `sorted_values[-1]` | Range ceiling |

The implementation uses only the standard library's `statistics` module -- no NumPy dependency (`stats.py:15-18`). Two edge cases are handled: empty input returns all zeros (defensive; the runner should not pass an empty list), and a single-sample input reports that value as `mean`/`median`/`p95`/`min`/`max` with `stdev = 0.0`, because `statistics.stdev` raises on one value and zero spread is the correct semantic answer (`stats.py:20-24`, `stats.py:32-36`).

p99 is deliberately not reported: at the default warm-run count of 50 a single-sample p99 estimate is judged too noisy to be useful, and the raw per-run `RunMetric` list is preserved so any consumer can compute other quantiles itself (`stats.py:8-13`).

## Persistence

The cold `RunMetric`, the warm `RunMetric` list, and the summary are assembled into a `BenchmarkResult` (`mode="client"`) and saved to the output directory (`runner/_engine.py::_assemble_result`). The `try / finally` around the measurement body guarantees the client is closed even if a query or the save step raises (`runner/_engine.py::run_async`, `runner/_engine.py::run_sync`).
