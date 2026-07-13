"""Behavioural guard for the four benchmark runners over the shared engine.

Exercises each ``{server,client}_mode_{async,sync}`` entrypoint with in-memory
fakes (no Docker, no database) and asserts the assembled ``BenchmarkResult``:
the mode/side wiring, cold vs warm ``RunMetric`` shape, the warm memory triple
copied onto every warm metric, and that the client is always closed. This pins
the strategy wiring after the four bodies were folded onto ``runner._engine``.

Server mode injects a fake memory monitor via the factory; client mode uses the
real ``ClientMemoryMonitor`` (it only samples this process's RSS, so it runs
offline) and the real Agg-backend plot.
"""

import json
from pathlib import Path
from typing import Any, cast

from graphonauts.base.queries import NativeQuery, Query
from graphonauts.base.results import BenchmarkResult
from graphonauts.runner.client_mode_async import run_client_mode_async
from graphonauts.runner.client_mode_sync import run_client_mode_sync
from graphonauts.runner.server_mode_async import run_server_mode_async
from graphonauts.runner.server_mode_sync import run_server_mode_sync
from graphonauts.utils import ContainerManager

QUERY = Query(canonical_id="Q-S1", category="indexed", name="probe", description="test probe", params={"person_id": 933})
NATIVE = NativeQuery(canonical_id="Q-S1", query="SELECT 1")
RUNS = 3


class FakeMonitor:
    """Context-manager memory monitor with fixed snapshot values."""

    def __init__(self, baseline: float, peak: float) -> None:
        self.baseline_mb = baseline
        self.peak_mb = peak
        self.memory_usage_mb = peak - baseline
        self.plots: list[str] = []

    def __enter__(self) -> "FakeMonitor":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None

    def plot(self, save_path: str, show: bool = False) -> None:
        self.plots.append(save_path)


class FakeServerTimer:
    def __init__(self) -> None:
        self.calls = 0

    async def measure(self, client: Any, native_query: NativeQuery, params: dict[str, Any]) -> tuple[float, list[Any]]:
        self.calls += 1
        return 0.001 * self.calls, []

    def measure_sync(self, client: Any, native_query: NativeQuery, params: dict[str, Any]) -> tuple[float, list[Any]]:
        self.calls += 1
        return 0.001 * self.calls, []


class FakeClient:
    def __init__(self) -> None:
        self.closed = False

    async def areconnect(self) -> None:
        return None

    def reconnect(self) -> None:
        return None

    async def afetch(self, query: str, params: dict[str, Any]) -> list[Any]:
        return []

    def fetch(self, query: str, params: dict[str, Any]) -> list[Any]:
        return []

    async def aclose(self) -> None:
        self.closed = True

    def close(self) -> None:
        self.closed = True


class FakeContainerManager:
    def restart_and_wait(self) -> None:
        return None


def _cm() -> ContainerManager:
    return cast(ContainerManager, FakeContainerManager())


def _assert_common(result: BenchmarkResult, mode: str, api_style: str, output_dir: Path) -> None:
    assert result.database == "neo4j"
    assert result.client_name == "test_client"
    assert result.query_id == "Q-S1"
    assert result.mode == mode
    assert result.api_style == api_style
    assert result.params == {"person_id": 933}
    assert result.cold.run_index == 0
    assert [m.run_index for m in result.warm] == list(range(1, RUNS + 1))
    assert set(result.summary) == {"mean", "median", "p95", "stdev", "min", "max"}
    saved = json.loads((output_dir / "benchmark.json").read_text())
    assert saved["mode"] == mode


def _make_server_factory(monitors: list[FakeMonitor]) -> Any:
    def factory() -> FakeMonitor:
        monitor = FakeMonitor(baseline=180.0, peak=200.0)
        monitors.append(monitor)
        return monitor

    return factory


async def test_server_mode_async(tmp_path: Path) -> None:
    client = FakeClient()
    timer = FakeServerTimer()
    monitors: list[FakeMonitor] = []
    result = await run_server_mode_async(
        db_name="neo4j",
        client_name="test_client",
        api_style="async",
        client=client,
        query=QUERY,
        native_query=NATIVE,
        server_timer=timer,
        container_manager=_cm(),
        server_monitor_factory=_make_server_factory(monitors),
        runs=RUNS,
        output_dir=tmp_path,
    )
    _assert_common(result, "server", "async", tmp_path)
    assert timer.calls == RUNS + 1  # one cold + RUNS warm
    assert result.cold.server_memory_usage_mb == 20.0
    assert result.cold.client_memory_peak_mb is None
    for m in result.warm:
        assert m.server_memory_usage_mb == 20.0
        assert m.client_memory_peak_mb is None
    assert client.closed
    assert any(p.endswith("memory.png") for p in monitors[0].plots)


def test_server_mode_sync(tmp_path: Path) -> None:
    client = FakeClient()
    timer = FakeServerTimer()
    monitors: list[FakeMonitor] = []
    result = run_server_mode_sync(
        db_name="neo4j",
        client_name="test_client",
        api_style="sync",
        client=client,
        query=QUERY,
        native_query=NATIVE,
        server_timer=timer,
        container_manager=_cm(),
        server_monitor_factory=_make_server_factory(monitors),
        runs=RUNS,
        output_dir=tmp_path,
    )
    _assert_common(result, "server", "sync", tmp_path)
    assert timer.calls == RUNS + 1
    assert result.cold.server_memory_usage_mb == 20.0
    assert all(m.client_memory_peak_mb is None for m in result.warm)
    assert client.closed


async def test_client_mode_async(tmp_path: Path) -> None:
    client = FakeClient()
    result = await run_client_mode_async(
        db_name="neo4j",
        client_name="test_client",
        api_style="async",
        client=client,
        query=QUERY,
        native_query=NATIVE,
        container_manager=_cm(),
        runs=RUNS,
        output_dir=tmp_path,
    )
    _assert_common(result, "client", "async", tmp_path)
    assert result.cold.client_memory_peak_mb is not None
    assert result.cold.server_memory_peak_mb is None
    for m in result.warm:
        assert m.client_memory_peak_mb is not None
        assert m.server_memory_peak_mb is None
    assert client.closed
    assert (tmp_path / "client_memory.png").exists()


def test_client_mode_sync(tmp_path: Path) -> None:
    client = FakeClient()
    result = run_client_mode_sync(
        db_name="neo4j",
        client_name="test_client",
        api_style="sync",
        client=client,
        query=QUERY,
        native_query=NATIVE,
        container_manager=_cm(),
        runs=RUNS,
        output_dir=tmp_path,
    )
    _assert_common(result, "client", "sync", tmp_path)
    assert result.cold.client_memory_peak_mb is not None
    assert all(m.server_memory_peak_mb is None for m in result.warm)
    assert client.closed
    assert (tmp_path / "client_memory.png").exists()
