"""Benchmark runner -- orchestration of cold prep, warm runs, and persistence.

This package owns the two-mode measurement methodology described in
docs/architecture.md: ``--mode server`` reports engine-only execution
time (per-DB mechanism in ``adapters/<db>/server_timer.py``), and
``--mode client`` reports end-to-end wall-clock including driver
overhead, wire transit, and result hydration. Cold runs always
execute after a container restart and OS page-cache drop; warm runs
execute back-to-back against the now-hot cache. ``runs`` warm
iterations are summarised by ``runner.stats.compute_summary`` and
persist alongside the cold datapoint as a single ``BenchmarkResult``.

Public entry point: ``runner.dispatch.run_benchmark`` -- the typer
benchmark command imports and calls it. Internally the dispatch picks the
``server_mode_async`` or ``client_mode_async`` runner based on ``--mode``;
both are thin strategy wrappers over the shared cold/warm engine in
``runner._engine``.
"""
