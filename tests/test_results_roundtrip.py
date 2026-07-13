"""Round-trip tests for the persisted result dataclasses.

Every measurement-producing command writes a result dataclass to JSON; these
pin that each survives a ``save`` -> ``load`` cycle unchanged, so historical
runs stay readable without re-executing them.
"""

from pathlib import Path

from graphonauts.base.results import (
    BenchmarkResult,
    LoadResult,
    RunMetric,
    VerifyEntry,
    VerifyResult,
)


def test_load_result_roundtrip(tmp_path: Path) -> None:
    result = LoadResult(
        database="postgres",
        timestamp=1_700_000_000.0,
        total_time_s=12.5,
        memory_baseline_mb=100.0,
        memory_peak_mb=250.0,
        memory_usage_mb=150.0,
        per_entity_seconds={"Person": 1.5, "Comment": 8.0},
    )
    assert LoadResult.load(result.save(tmp_path)) == result


def test_verify_result_roundtrip(tmp_path: Path) -> None:
    result = VerifyResult(
        database="neo4j",
        timestamp=1_700_000_000.0,
        entries=[
            VerifyEntry(entity="Person", expected=9_892, actual=9_892, ok=True),
            VerifyEntry(entity="Forum", expected=90_492, actual=90_491, ok=False),
        ],
        all_ok=False,
    )
    assert VerifyResult.load(result.save(tmp_path)) == result


def test_benchmark_result_roundtrip(tmp_path: Path) -> None:
    result = BenchmarkResult(
        database="neo4j",
        client_name="neo4j_async",
        query_id="Q-S1",
        mode="server",
        api_style="async",
        params={"person_id": 933},
        cold=RunMetric(
            run_index=0,
            elapsed_s=0.01,
            server_memory_peak_mb=200.0,
            server_memory_baseline_mb=180.0,
            server_memory_usage_mb=20.0,
        ),
        warm=[
            RunMetric(
                run_index=1,
                elapsed_s=0.005,
                server_memory_peak_mb=210.0,
                server_memory_baseline_mb=185.0,
                server_memory_usage_mb=25.0,
            ),
        ],
        summary={"mean": 0.005, "median": 0.005, "p95": 0.005, "stdev": 0.0, "min": 0.005, "max": 0.005},
        timestamp=1_700_000_000.0,
    )
    loaded = BenchmarkResult.load(result.save(tmp_path))
    assert loaded == result
    assert loaded.cold.run_index == 0
    assert loaded.warm[0].server_memory_usage_mb == 25.0
    assert loaded.warm[0].client_memory_usage_mb is None
