"""Result types for load, verify, and benchmark commands.

This module defines the persistence shape every command in the framework
records to disk so that downstream tooling (a report-renderer, ad-hoc
analysis scripts, cross-DB equivalence checks)
can read historical runs without re-executing them. Three result kinds
correspond to the three measurement-producing commands:

- ``LoadResult`` records per-DB ingest outcomes: total time, server
  memory before / after / delta, and an optional per-entity breakdown.
- ``VerifyResult`` records per-entity count verification: expected,
  actual, ok flag, plus an aggregate pass/fail. Multiple entries per
  database.
- ``BenchmarkResult`` records the outcome of a single benchmark
  invocation -- one (database, client, query, mode) tuple, one cold
  iteration plus N warm iterations, with summary statistics over the
  warm window. The benchmark dataclass is intentionally nested
  (``cold: RunMetric``, ``warm: list[RunMetric]``) so per-run timings
  survive into downstream analysis without being collapsed into the
  aggregate.

All three dataclasses serialise via ``save()`` and round-trip via
``load()``. The benchmark path layout is hierarchical and
discovery-friendly: ``results/benchmark/<db>/<client>/<query_id>/<mode>/<timestamp>/benchmark.json``.
The per-client segment disambiguates the same canonical query under
different drivers of the same DB, so one driver's results never overwrite
a sibling driver's.
"""

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal


@dataclass
class LoadResult:
    """Outcome of a single ``graphonauts load <db>`` invocation."""

    database: str
    timestamp: float
    total_time_s: float
    memory_baseline_mb: float = 0.0
    memory_peak_mb: float = 0.0
    memory_usage_mb: float = 0.0
    per_entity_seconds: dict[str, float] = field(default_factory=dict)

    def save(self, directory: Path) -> Path:
        """Persist as ``directory/load.json``. Creates parent dirs as needed."""
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "load.json"
        path.write_text(json.dumps(asdict(self), indent=2))
        return path

    @classmethod
    def load(cls, path: Path) -> "LoadResult":
        """Round-trip a saved ``load.json`` back into a dataclass."""
        return cls(**json.loads(path.read_text()))


@dataclass
class VerifyEntry:
    """Single entity's verify outcome."""

    entity: str
    expected: int | None  # None when EXPECTED_COUNTS_SF1 has no entry yet
    actual: int
    ok: bool


@dataclass
class VerifyResult:
    """Aggregated outcome of ``graphonauts verify <db>``."""

    database: str
    timestamp: float
    entries: list[VerifyEntry]
    all_ok: bool

    def save(self, directory: Path) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "verify.json"
        # asdict is recursive over dataclasses
        data: dict[str, Any] = {
            "database": self.database,
            "timestamp": self.timestamp,
            "all_ok": self.all_ok,
            "entries": [asdict(e) for e in self.entries],
        }
        path.write_text(json.dumps(data, indent=2))
        return path

    @classmethod
    def load(cls, path: Path) -> "VerifyResult":
        """Round-trip a saved ``verify.json`` back into a dataclass."""
        data = json.loads(path.read_text())
        data["entries"] = [VerifyEntry(**e) for e in data["entries"]]
        return cls(**data)


@dataclass
class RunMetric:
    """Per-run measurement within a ``BenchmarkResult``.

    A benchmark invocation records one cold run (``run_index == 0``)
    and ``runs`` warm runs (``run_index == 1..runs``). The cold run
    always executes immediately after a container restart and OS
    page-cache drop; the warm runs execute back-to-back against the
    now-hot cache. Splitting them lets the summary statistics speak
    only for steady-state behaviour while the cold datapoint preserves
    the worst-case latency a real client first contacting the DB would
    see.

    Memory fields are captured per-phase: the cold run gets its own
    monitor window (covering just the single cold measurement), the
    warm runs share a second monitor window (covering all warm
    iterations). Every warm ``RunMetric`` carries the same warm-window
    values because per-run sampling at sub-millisecond granularity
    would dominate timing -- one set of warm stats is the honest
    number, with the raw per-warm-iteration values implicit in the
    timing summary.

    Three facets are stored for each side (server and client):

    * ``*_baseline_mb`` is the memory at the start of the monitor
      window (after container restart for cold; after cold for warm).
    * ``*_peak_mb`` is the max memory reached during the window.
    * ``*_usage_mb`` is the delta -- peak minus baseline -- isolating
      what the workload allocated above its idle footprint.

    Only one side populates per benchmark mode. ``--mode server``
    fills the ``server_memory_*`` fields and leaves the
    ``client_memory_*`` fields ``None``; ``--mode client`` fills the
    client fields and leaves the server fields ``None``. The choice
    is intentional: each mode measures exactly what its name
    promises (engine vs Python process). The mode that did the run
    is recorded on the enclosing ``BenchmarkResult.mode``, so
    downstream readers can tell which side is meaningful without
    inspecting which fields are non-null.

    Attributes:
        run_index: 0 for the cold run, 1..N for warm runs in execution
            order.
        elapsed_s: Engine execution time (``mode="server"``) or
            end-to-end wall-clock including wire transit and result
            hydration (``mode="client"``).
        server_memory_peak_mb: Max server-container memory during this
            run's monitor window, in megabytes.
        server_memory_baseline_mb: Server-container memory at the
            start of this run's monitor window, in megabytes. For the cold
            run the baseline is sampled only after the post-restart cache
            drop's transient memory spike has settled (see
            ``ContainerManager.restart_and_wait``), so it reflects the true
            idle floor rather than the inflated reading immediately after
            the drop -- without the settle, peak never exceeds this baseline
            and ``usage`` floors at 0 for file-backed engines like ArangoDB.
        server_memory_usage_mb: ``peak - baseline`` over this run's
            window, in megabytes.
        client_memory_peak_mb: Max Python-process RSS during this
            run's monitor window, in megabytes. ``None`` in
            ``server`` mode.
        client_memory_baseline_mb: Python-process RSS at the start
            of this run's monitor window, in megabytes. ``None`` in
            ``server`` mode.
        client_memory_usage_mb: ``peak - baseline`` of the Python
            process over this run's window, in megabytes. ``None``
            in ``server`` mode.
    """

    run_index: int
    elapsed_s: float
    server_memory_peak_mb: float | None = None
    server_memory_baseline_mb: float | None = None
    server_memory_usage_mb: float | None = None
    client_memory_peak_mb: float | None = None
    client_memory_baseline_mb: float | None = None
    client_memory_usage_mb: float | None = None


@dataclass
class BenchmarkResult:
    """Outcome of a single ``graphonauts benchmark`` invocation.

    One ``BenchmarkResult`` corresponds to one (database, client, query,
    mode) tuple measured at one point in time. Persistence is one JSON
    file per invocation at the path
    ``results/benchmark/<database>/<client_name>/<query_id>/<mode>/<timestamp>/benchmark.json``
    -- the per-client segment is essential because the same canonical
    query gets measured under multiple drivers of the same DB (raw sync,
    raw async, OGM tiers); collapsing them into one directory would
    overwrite older results with newer ones from a sibling adapter.

    The two-mode methodology reports engine-only time and end-to-end
    wall-clock side by side. Engine-only time comes from the per-DB
    server-time mechanism (EXPLAIN ANALYZE plan time on Postgres, Bolt
    ResultSummary on Neo4j and Memgraph, cursor execution stats on
    ArangoDB, gRPC processing latency on Dgraph, graphd-reported latency
    on NebulaGraph, and a wire-trip proxy on OrientDB). Wall-clock time
    comes from a ``TimeMonitor`` around the client call. Both modes
    persist with the same dataclass shape; the ``mode`` field
    discriminates.

    Attributes:
        database: One of the keys in ``commands.DB_MODULES``
            (``"postgres"``, ``"neo4j"``, ``"memgraph"``, ...).
        client_name: Slug from the adapter's ``CLIENTS`` registry
            (``"asyncpg"``, ``"neo4j_async"``, ``"neomodel"``,
            ``"pyorientdb"``, ...).
        query_id: Canonical query identifier (``"Q-S1"``, ``"Q-G3"``,
            ...) -- matches an entry in ``base.queries.QUERY_CATALOG``.
        mode: ``"server"`` for engine-only timing, ``"client"`` for
            end-to-end wall-clock.
        api_style: The client class's declared ``api_style`` ClassVar
            (``"sync"`` or ``"async"``) -- persisted so downstream
            analysis can distinguish wrapped-sync from native-async
            without re-querying the adapter package.
        params: Frozen copy of the canonical ``Query.params`` used for
            this invocation. Snapshotted because the catalog values can
            be re-calibrated between benchmark runs and report
            rendering; the persisted params are authoritative for
            interpreting the run.
        cold: Single ``RunMetric`` for the cold run (``run_index == 0``).
        warm: ``runs`` warm ``RunMetric`` instances in execution order.
        summary: Aggregate statistics over the warm ``elapsed_s`` values
            (``mean``, ``median``, ``p95``, ``stdev``, ``min``,
            ``max``). Computed by ``runner.stats.compute_summary``.
        timestamp: Unix epoch seconds at the start of the invocation.
    """

    database: str
    client_name: str
    query_id: str
    mode: Literal["server", "client"]
    api_style: Literal["sync", "async"]
    params: dict[str, Any]
    cold: RunMetric
    warm: list[RunMetric]
    summary: dict[str, float]
    timestamp: float

    def save(self, directory: Path) -> Path:
        """Persist as ``directory/benchmark.json``. Creates parent dirs."""
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "benchmark.json"
        path.write_text(json.dumps(asdict(self), indent=2))
        return path

    @classmethod
    def load(cls, path: Path) -> "BenchmarkResult":
        """Round-trip a saved ``benchmark.json`` back into a dataclass.

        Reconstructs nested ``RunMetric`` instances from their dict form.
        ``mode`` and ``api_style`` are deserialised as plain strings and
        narrowed back to Literal types implicitly via the dataclass
        constructor -- the values are trusted because they were
        validated at write time.
        """
        data = json.loads(path.read_text())
        data["cold"] = RunMetric(**data["cold"])
        data["warm"] = [RunMetric(**m) for m in data["warm"]]
        return cls(**data)
