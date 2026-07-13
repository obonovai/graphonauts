# Server memory measurement

Server-side memory is the resident memory of the database engine's Docker container(s) during a benchmark or load operation, measured by sampling the Docker Engine's cgroup statistics, subtracting the Linux page cache, and reporting the peak growth over the measurement window. Single-container engines use `ServerMemoryMonitor`; distributed engines that span several containers use `MultiServerMemoryMonitor`, which sums per-container readings into one aggregate timeline. Both report three numbers per window -- baseline, peak, and delta (`peak - baseline`) -- in megabytes.

## Scope

This document owns the server-side memory mechanism: Docker stats sampling, the page-cache adjustment, the baseline/peak/delta model, sampling cadence, and multi-container aggregation. Adjacent topics live elsewhere:

- Client-side memory (the benchmark driver's own process RSS via `psutil`) is measured separately -- see [client memory](client-memory.md).
- Wall-clock timing on the server and the cold/warm phase model that drives when these monitors run is in [server time](server-time.md); client-observed timing is in [client time](client-time.md).
- Container lifecycle (compose up/down, health checks, host page-cache dropping) is a lifecycle concern, not a measurement concern -- see [architecture](../architecture.md).

## What is measured

Both monitors read the Docker Engine per-container statistics endpoint, which reports cgroup-level resource usage. Two extraction styles are used:

- A **baseline** and every **final** reading are taken with a single non-streaming call, `container.stats(stream=False)` (`utils/server_memory_monitor.py:202-205`).
- The continuous **samples** in the single-container monitor come from the streaming form, `container.stats(stream=True, decode=True)`, which the Docker Engine emits at approximately one-second intervals (`utils/server_memory_monitor.py:207-210`; module docstring, `utils/server_memory_monitor.py:8-13`).

Every reading is passed through the same cache-adjustment function, so baseline, streamed samples, and the final reading are directly comparable.

### Cache-adjusted memory

Raw container memory usage includes the Linux page cache, which is large for I/O-heavy graph databases and does not reflect the engine's own heap/stack/mmap footprint. `_extract_cache_adjusted_memory` subtracts the cache component from total usage (`utils/server_memory_monitor.py:63-71`):

```python
usage = int(stats["usage"])
cache = int(stats.get("stats", {}).get("inactive_file", 0)) or int(stats.get("stats", {}).get("cache", 0))
return usage - cache
```

- `usage` is `memory_stats.usage` from the Docker stats payload; the caller passes `stats["memory_stats"]` into the function (`utils/server_memory_monitor.py:205`).
- The cache term prefers `inactive_file` (reported under cgroups v2) and falls back to `cache` (reported under cgroups v1). Because the two lookups are joined with `or`, a zero or absent `inactive_file` falls through to the v1 `cache` field.
- The returned value is cache-adjusted memory in **bytes**.

All internal state (`baseline_memory`, `peak_memory`, and each `MemoryDataPoint.memory`) is stored in bytes; the public properties convert to MB by dividing by `1024 * 1024` (`utils/server_memory_monitor.py:59-60`, `:111-130`).

## Baseline, peak, delta

A monitor is a context manager. `start()` records the baseline, seeds the peak to the baseline, and launches a background daemon thread; `stop()` halts the thread and takes one last reading (`utils/server_memory_monitor.py:132-157`).

| Quantity | Property | Definition | Source |
|---|---|---|---|
| Baseline | `baseline_mb` | Cache-adjusted memory sampled once at `start()` | `utils/server_memory_monitor.py:134-137`, `:111-116` |
| Peak | `peak_mb` | Maximum cache-adjusted sample seen across the whole window, including the final `stop()` reading | `utils/server_memory_monitor.py:221-222`, `:150-152`, `:118-123` |
| Delta | `memory_usage_mb` | `peak_memory - baseline_memory`, in MB | `utils/server_memory_monitor.py:126-130` |

Delta (`peak - baseline`) is the headline figure: it attributes the growth in engine memory to the operation being measured rather than to whatever the container was already holding when monitoring began. The three values are what the load command persists (`memory_baseline_mb`, `memory_peak_mb`, `memory_usage_mb`) after rounding to 6 decimal places (`commands/load.py:74-76`).

### Cold baseline: settling after the cache drop

The delta model assumes the baseline is the operation's idle floor. For the cold phase that assumption is fragile. Cold-prep restarts the container and drops the host page cache (`utils/container_manager.py::restart_and_wait`, `utils/container_manager.py::_drop_host_caches`); the `echo 3 > drop_caches` resets the cgroup `inactive_file` counter toward 0 while `usage` stays high, so the next cache-adjusted reading (`usage - inactive_file`) is transiently *inflated* and only reconverges to the true floor over several seconds. Because `start()` seeds the peak to the baseline and the sampling loop only ever raises it (`utils/server_memory_monitor.py::start`, `utils/server_memory_monitor.py::_monitor_loop`), a baseline taken inside that spike cannot be recovered: if the working set settles *below* the inflated reading, peak never exceeds baseline and the delta floors at **0**.

This hits file-backed engines hardest. ArangoDB (RocksDB) reads a large volume of data files around restart, so its post-drop reading was inflated by hundreds of MB and *every* cold query reported `usage = 0`, while the memory timeline showed the reading starting at its highest point and decaying. In-memory Memgraph and fixed-`shared_buffers` Postgres do not inflate this way, so their cold baseline was already a true floor and their cold deltas were non-zero -- the artifact was ArangoDB-specific despite the shared harness.

To restore the model, `restart_and_wait` ends with `_wait_for_memory_settle` (`utils/container_manager.py::_wait_for_memory_settle`), which polls the cache-adjusted reading and returns once consecutive samples change by less than `MEMORY_SETTLE_DELTA_MB` for `MEMORY_SETTLE_STABLE_TICKS` ticks, or once `MEMORY_SETTLE_MAX_S` elapses (a hard cap so a container whose memory never flattens cannot hang the run). The cold baseline is then sampled on the settled floor.

One residual limit is inherent, not removed by the settle: a query whose whole execution is shorter than the ~1 s stats cadence yields too few samples to observe growth, so its cold delta can still read ~0 -- but now against a correct baseline rather than an inflated one.

### Peak capture at stop

`stop()` sets the monitoring flag false, joins the thread with a bounded timeout (`MONITOR_JOIN_TIMEOUT_S = 1.0` seconds; `utils/server_memory_monitor.py:48`, `:143-147`), then takes a final non-streaming reading and promotes it to the new peak if it exceeds the recorded peak (`utils/server_memory_monitor.py:149-152`). This catches an allocation that lands between the last streamed sample and the stop call.

### Thread safety and defensive skipping

Peak/baseline reads and writes are guarded by a `threading.Lock` shared between the sampling thread and the property getters (`utils/server_memory_monitor.py:94`, `:216`, `:113`). In the streaming loop, a partial stats payload that raises `KeyError` or `TypeError` is skipped rather than aborting monitoring (`utils/server_memory_monitor.py:223-224`); any other thread-level exception is logged at debug level and ends the loop quietly (`utils/server_memory_monitor.py:225-226`).

## Multi-container aggregation

`MultiServerMemoryMonitor` mirrors the single-container public interface -- `start`/`stop`, `baseline_mb`/`peak_mb`/`memory_usage_mb`, `plot` -- so callers pick a monitor purely by whether the adapter's `container_name` config is a `str` or a `list[str]` (`utils/multi_server_memory_monitor.py:14-21`, `:53-60`). Selection is a plain `isinstance` check at the call sites (`runner/dispatch.py:71-73`, `commands/load.py:57-60`).

### Parallel polling instead of streaming

The Docker streaming-stats API cannot be multiplexed across containers, so this monitor polls instead of streaming. Each tick, all containers are read in parallel through a `ThreadPoolExecutor` sized to the container count, each worker calling `container.stats(stream=False)` (`utils/multi_server_memory_monitor.py:250-281`). The loop then sleeps one second between ticks (`utils/multi_server_memory_monitor.py:293-310`).

Parallelism is deliberate: a non-streaming stats call is described in-source as an approximately two-second synchronous round-trip, so nine sequential NebulaGraph reads would push the sampling cadence to roughly 18 seconds; reading in parallel keeps the cadence close to the single-container case regardless of cluster size (`utils/multi_server_memory_monitor.py:250-264`).

### Sum-then-delta

Per tick, each container's cache-adjusted reading is computed with the same `_extract_cache_adjusted_memory` function reused from the single-container module (`utils/multi_server_memory_monitor.py:44-48`, `:269`). The readings are **summed** into one aggregate value that feeds the shared baseline/peak/delta logic (`utils/multi_server_memory_monitor.py:123`, `:148`, `:296`, `:305-306`). Per-container series are also retained so a per-container breakdown can be plotted alongside the aggregate (`utils/multi_server_memory_monitor.py:70`, `:302-303`, `plot_per_container` at `:213-248`).

### Late-appearing containers

Some engines create a container partway through an operation. A container that does not yet exist raises an exception from its worker; the executor swallows it and reports **0 bytes** for that container on that tick (`utils/multi_server_memory_monitor.py:266-281`). Sum-then-delta then gives the intended semantics: a late container contributes 0 to the baseline (it did not exist at `start()`), and its full footprint appears in the peak once it boots, so `peak - baseline` attributes that footprint to the operation that created it (`utils/multi_server_memory_monitor.py:113-128`, docstring `:22-28`).

### Which engines use which monitor

The two distributed cases documented in-source:

| Engine | Containers | Monitor | Notes |
|---|---|---|---|
| Single-container (e.g. Postgres, Neo4j, Memgraph, ArangoDB) | 1 | `ServerMemoryMonitor` | Streaming stats, ~1 s cadence |
| Dgraph | zero coordinator + alpha | `MultiServerMemoryMonitor` | alpha boots only after `dgraph bulk` completes; treated as 0 until it appears, then its startup footprint lands in the peak (`utils/multi_server_memory_monitor.py:6-10`) |
| NebulaGraph | 9 (metad + storaged + graphd, 3 of each) | `MultiServerMemoryMonitor` | Summed across all 9 per tick (`utils/multi_server_memory_monitor.py:11-13`) |

The single-container engine list above reflects the examples named in the multi-monitor docstring (`utils/multi_server_memory_monitor.py:3-4`); per-engine loading specifics live in [loading overview](../loading/overview.md) and the per-database loading docs.

## Fresh monitor per phase

The benchmark runner creates a **new** monitor instance for each phase (cold, warm) rather than reusing one, because a monitor's `start()` overwrites its baseline/peak state; a fresh instance lets each phase record an independent baseline, peak, and delta before the runner snapshots the results (`runner/dispatch.py:66-73`). The cold/warm phase model itself -- including host page-cache dropping between phases -- is owned by [server time](server-time.md).

## Reading before sampling

A non-streaming stats read on a container that exists but has not finished booting can return an empty `memory_stats` dict, which makes the cache adjustment fail with `KeyError: 'usage'`. Callers therefore gate on container readiness (`ContainerManager.wait_for_healthy`) before the monitor's baseline read runs (`utils/container_manager.py::wait_for_healthy`, invoked at `commands/load.py:52-60`).

## Outputs

Each monitor can render its timeline to a PNG: a blue current-memory line, a green dashed baseline, and a red peak marker (`utils/server_memory_monitor.py:158-200`; multi-container aggregate at `utils/multi_server_memory_monitor.py:159-211`). `MultiServerMemoryMonitor` additionally emits a per-container plot with one line per container, shortening compose replica suffixes and project prefixes in the legend (`utils/multi_server_memory_monitor.py:213-248`, `_short_label` at `:315-330`). The load command writes `memory.png` and, for multi-container engines, `memory_per_container.png` next to the numeric results (`commands/load.py:80-82`).
