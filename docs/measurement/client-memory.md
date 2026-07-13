# Client memory measurement

Client-side memory is the resident set size (RSS) of the Python process running the benchmark client. It is sampled by polling `psutil.Process(pid).memory_info().rss` from a background daemon thread at a fixed 50 ms cadence, tracking a baseline (at monitor start), a peak (over the monitoring window), and their difference (delta / usage). RSS captures everything the interpreter has resident in physical RAM during a query -- driver buffers, deserialized result rows, and OGM-hydrated objects -- which are the variables of interest for the OGM-vs-raw and sync-vs-async comparisons. The implementation lives in `src/graphonauts/utils/client_memory_monitor.py` and is driven by the client-mode runner `src/graphonauts/runner/client_mode_async.py`.

## Scope

This doc owns **client-side** memory measurement only. For adjacent topics see:

- [server-memory.md](server-memory.md) -- server-container memory via the Docker stats API (the dual measurement).
- [client-time.md](client-time.md) -- end-to-end client wall-clock timing (`TimeMonitor`), which brackets the same query calls.
- [server-time.md](server-time.md) -- server-reported query time.
- [architecture.md](../architecture.md) -- the two-mode (`server` / `client`) benchmark methodology.

Server-side memory is **not** tracked in `--mode client`: every `RunMetric`'s `server_memory_*` fields stay `None` in this path (`runner/client_mode_async.py:24-26`). Conversely, this client monitor is the `--mode client` counterpart of the server monitor and mirrors its interface (`utils/client_memory_monitor.py:23-25`).

## What is measured

The metric is the RSS of a single OS process, read via psutil:

```python
def _get_rss(self) -> int:
    return int(self.process.memory_info().rss)
```

(`utils/client_memory_monitor.py:200-201`). RSS reflects all memory the Python interpreter currently has resident in physical RAM, including deserialized result rows, ORM/OGM-instantiated objects, driver buffers, and the interpreter itself (`utils/client_memory_monitor.py:10-16`).

### Process target

By default the monitor targets the current process, `os.getpid()` (`utils/client_memory_monitor.py:74-76`). An explicit `pid` can be passed to `ClientMemoryMonitor(pid=...)` to monitor a different process (`utils/client_memory_monitor.py:74-75`). In `--mode client`, cold runs happen in-process (no subprocess), so the measured process is the runner's own interpreter (`runner/client_mode_async.py:35-39`).

## Polling mechanism

`start()` records the wall-clock start time, takes the baseline RSS reading, seeds the peak with that baseline, records the first data point at `timeline=0.0`, then launches a daemon thread running `_monitor_loop` (`utils/client_memory_monitor.py:124-133`).

The loop samples RSS, appends a `MemoryDataPoint` with the elapsed time offset, updates the peak if the current sample exceeds it, and sleeps for the poll interval -- repeating until monitoring stops:

```python
while self._monitoring:
    current = self._get_rss()
    ...
    if self.peak_memory is None or current > self.peak_memory:
        self.peak_memory = current
    time.sleep(POLL_INTERVAL_S)
```

(`utils/client_memory_monitor.py:203-217`). If the target process disappears or access is denied mid-poll (`psutil.NoSuchProcess`, `psutil.AccessDenied`), the loop breaks cleanly (`utils/client_memory_monitor.py:215-216`).

`stop()` clears the monitoring flag, joins the thread (with a `MONITOR_JOIN_TIMEOUT_S = 1.0` second timeout), takes one final RSS sample, folds it into the peak if larger, and appends it as a final data point (`utils/client_memory_monitor.py:135-148`, constant at `:49`).

Because sampling runs on a background thread while the query executes on the main thread, memory monitoring and the query call proceed concurrently.

### Cadence and constants

| Constant | Value | Meaning | Source |
| --- | --- | --- | --- |
| `POLL_INTERVAL_S` | `0.05` (50 ms) | sleep between RSS samples in the monitor loop | `utils/client_memory_monitor.py:50` |
| `MONITOR_JOIN_TIMEOUT_S` | `1.0` (1 s) | max wait for the daemon thread to join on `stop()` | `utils/client_memory_monitor.py:49` |

The 50 ms cadence is a fixed interval, not adaptive.

## Why polling instead of `resource.getrusage`

`resource.getrusage` returns the process's **lifetime peak** RSS, which conflates all prior allocations with the query under measurement. A polled timeline lets the runner isolate the memory delta attributable to a single cold query (`utils/client_memory_monitor.py:18-21`). Polling establishes a fresh baseline at the moment the monitor starts, so the reported delta is relative to that start rather than to process launch.

## Baseline, peak, delta

The monitor exposes three MB-valued properties, each derived from the underlying byte counters and each guarded by a lock shared with the polling thread:

| Property | Definition | Source |
| --- | --- | --- |
| `baseline_mb` | RSS captured at `start()`, in MB; `0.0` if unset | `utils/client_memory_monitor.py:103-108` |
| `peak_mb` | maximum RSS observed over the window, in MB; `0.0` if unset | `utils/client_memory_monitor.py:110-115` |
| `memory_usage_mb` | `peak - baseline` in MB (the delta); `0.0` if either is unset | `utils/client_memory_monitor.py:117-122` |

All three divide the byte counters by `1024 * 1024` (`utils/client_memory_monitor.py:108`, `:115`, `:122`). Individual samples expose the same conversion via `MemoryDataPoint.memory_mb` (`utils/client_memory_monitor.py:60-62`). The reads are taken under `self._lock` so a concurrent update from the polling thread cannot produce a torn read (`utils/client_memory_monitor.py:105`, `:112`, `:119`).

The delta (`memory_usage_mb`) is the headline number: it isolates the growth caused by the measured work, factoring out the interpreter's pre-existing footprint captured in the baseline.

## Cold vs warm capture in `--mode client`

The client-mode wrapper supplies `ClientMemoryMonitor` as the engine's `make_monitor` factory; the shared engine opens **two separate** instances -- one for the cold phase and one for the warm phase -- each used as a context manager (`__enter__` calls `start()`, `__exit__` calls `stop()`; `utils/client_memory_monitor.py:88-93`).

**Cold monitor.** Wraps the single first-query call issued after the container restart (`runner/_engine.py::run_async`). Its baseline / peak / usage capture what the first query against a cold engine cache allocates in the Python process -- driver buffers, deserialized rows, and OGM hydration on later phases (`runner/client_mode_async.py:1-15`). Because cold runs in-process against a freshly restarted container, the cold delta measures the delta from the in-process baseline to the first-query peak (`runner/client_mode_async.py:1-15`). The cold values are written directly onto the cold `RunMetric` (`runner/_engine.py::_cold_metric`).

**Warm monitor.** A single monitor wraps **all** `runs` warm iterations together (`runner/_engine.py::run_async`). Timing is bracketed per iteration by a separate `TimeMonitor` constructed inside each `measure_once` call so each call's `elapsed_s` is recorded individually, but there is only one memory measurement across the whole warm window. After the loop, the one warm peak / baseline / usage triple is copied onto every warm `RunMetric`, so all warm metrics carry the same memory numbers while preserving per-iteration timing variance (`runner/_engine.py::_apply_warm_memory`).

| Phase | Monitor scope | Memory numbers | Timing |
| --- | --- | --- | --- |
| Cold | one query (first after restart) | unique to that query | one cold `elapsed_s` |
| Warm | all `runs` iterations, one shared monitor | one triple copied to every warm metric | per-iteration `elapsed_s` |

These populate the `client_memory_peak_mb`, `client_memory_baseline_mb`, and `client_memory_usage_mb` fields of `RunMetric` (`base/results.py:161-163`; cold at `runner/_engine.py::_cold_metric`, warm at `runner/_engine.py::_apply_warm_memory`).

## Data points and plotting

Every sample is stored as a `MemoryDataPoint(timeline, memory)`, where `timeline` is seconds elapsed since `start()` and `memory` is RSS in bytes (`utils/client_memory_monitor.py:53-62`). The full list is retained on `data_points` for the timeline.

`plot()` renders the RSS timeline as a matplotlib line chart with a dashed baseline line and a peak marker, time axis in seconds, deliberately matching the server monitor's plot shape for side-by-side comparison (`utils/client_memory_monitor.py:150-198`). The client-mode runner saves the cold window's plot to `client_memory.png` in the output directory (`runner/_engine.py::plot_client`).

## Interface parity with the server monitor

`start()`, `stop()`, `baseline_mb`, `peak_mb`, `memory_usage_mb`, and `data_points` deliberately mirror `ServerMemoryMonitor` so the benchmark runner can treat both uniformly (`utils/client_memory_monitor.py:23-25`). See [server-memory.md](server-memory.md) for the server side.
