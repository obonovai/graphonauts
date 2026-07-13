"""Multi-container Docker memory monitor for distributed graph databases.

Single-container DBs (Postgres, Neo4j, Memgraph, ArangoDB) are well served by
``ServerMemoryMonitor``. Distributed DBs run across multiple containers and
need a monitor that aggregates across them:

- **Dgraph**: zero coordinator + alpha query/mutation server. The
  loader runs ``dgraph bulk`` inside zero and then brings alpha up to read the
  produced ``p`` directory; alpha's startup memory is real load cost that
  belongs in the per-DB peak.
- **NebulaGraph**: metad + storaged + graphd, 3 of
  each in the simple compose, 9 containers total.

**Design.** The class mirrors ``ServerMemoryMonitor``'s public interface so the
load and benchmark harnesses pick one or the other purely by ``isinstance``.
At each ~1 second tick, every container is polled in parallel via a
``ThreadPoolExecutor`` (``container.stats(stream=False)`` is a synchronous
~2 s call -- 9 sequential reads would dominate the sampling cadence). The
per-container readings are summed to produce one aggregate timeline; the
per-container series are also kept so we can render an "individual"
breakdown alongside the aggregate plot.

**Late-appearing containers.** Some loaders create a container partway
through the load (Dgraph alpha boots only after bulk completes). A missing
container raises ``docker.errors.NotFound`` from the executor; we treat that
as 0 bytes for that tick. Sum-then-delta gives the right semantics:
``peak - baseline`` correctly attributes the late container's full footprint
to the load operation that brought it into existence.

The streaming-stats API used by the single-container monitor cannot be
multiplexed across containers, so this class polls instead. The 1 Hz cadence
and parallel reads keep CPU overhead negligible (well under 1% in practice).
"""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import matplotlib.pyplot as plt

import docker
from graphonauts.utils.server_memory_monitor import (
    MONITOR_JOIN_TIMEOUT_S,
    MemoryDataPoint,
    _extract_cache_adjusted_memory,
)

logger = logging.getLogger(__name__)


class MultiServerMemoryMonitor:
    """Real-time Docker memory monitor that sums usage across containers.

    Public API matches ``ServerMemoryMonitor`` (``start``/``stop``,
    ``baseline_mb``/``peak_mb``/``memory_usage_mb``, ``plot``) so the load
    and benchmark commands can select one or the other purely by adapter
    config (``DatabaseConfig.container_name`` ``str`` vs ``list[str]``).
    """

    def __init__(self, container_names: list[str]):
        self.container_names = container_names
        self.client: Any = docker.from_env()  # type: ignore[attr-defined]

        self.baseline_memory: int | None = None
        self.peak_memory: int | None = None

        self.data_points: list[MemoryDataPoint] = []
        self._per_container_data: dict[str, list[MemoryDataPoint]] = {name: [] for name in container_names}
        self.start_time: float | None = None

        self._monitoring = False
        self._monitor_thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def __enter__(self) -> "MultiServerMemoryMonitor":
        self.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:  # type: ignore[no-untyped-def]
        self.stop()

    def __repr__(self) -> str:
        return (
            f"MultiServerMemoryMonitor(containers={len(self.container_names)}, "
            f"baseline={self.baseline_mb:.2f}MB, "
            f"peak={self.peak_mb:.2f}MB, "
            f"delta={self.memory_usage_mb:.2f}MB)"
        )

    @property
    def baseline_mb(self) -> float:
        with self._lock:
            if self.baseline_memory is None:
                return 0.0
            return self.baseline_memory / (1024 * 1024)

    @property
    def peak_mb(self) -> float:
        with self._lock:
            if self.peak_memory is None:
                return 0.0
            return self.peak_memory / (1024 * 1024)

    @property
    def memory_usage_mb(self) -> float:
        with self._lock:
            if self.baseline_memory is None or self.peak_memory is None:
                return 0.0
            return (self.peak_memory - self.baseline_memory) / (1024 * 1024)

    def start(self) -> None:
        """Begin memory monitoring across all containers.

        Records a baseline (summed and per-container) and spawns a daemon
        thread to continuously poll every container at ~1-second intervals.
        Containers that don't yet exist contribute 0 to the baseline; their
        full footprint shows up in the peak when they later boot.
        """
        self.start_time = time.time()
        per_container = self._get_per_container_memory()
        self.baseline_memory = sum(per_container.values())
        self.peak_memory = self.baseline_memory
        self.data_points = [MemoryDataPoint(timeline=0.0, memory=self.baseline_memory)]
        self._per_container_data = {
            name: [MemoryDataPoint(timeline=0.0, memory=mem)] for name, mem in per_container.items()
        }

        self._monitoring = True
        self._monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()

    def stop(self) -> None:
        """Stop monitoring and record a final memory sample.

        Mirrors the single-container monitor: signal the thread to terminate,
        wait for it (bounded), take one last reading. If the final reading
        exceeds the previously recorded peak, update peak. This catches
        last-tick allocations that happen between the final loop iteration
        and the stop call.
        """
        self._monitoring = False
        if self._monitor_thread is not None:
            self._monitor_thread.join(timeout=MONITOR_JOIN_TIMEOUT_S)

        per_container = self._get_per_container_memory()
        final_memory = sum(per_container.values())
        with self._lock:
            if self.peak_memory is None or final_memory > self.peak_memory:
                self.peak_memory = final_memory

            if self.start_time is not None:
                elapsed = time.time() - self.start_time
                self.data_points.append(MemoryDataPoint(timeline=elapsed, memory=final_memory))
                for name, mem in per_container.items():
                    self._per_container_data[name].append(MemoryDataPoint(timeline=elapsed, memory=mem))

    def plot(self, show: bool = False, save_path: str | None = None) -> None:
        """Render the aggregate (summed) memory timeline as a line chart.

        Same look as the single-container ``ServerMemoryMonitor.plot``: blue
        line for current memory, green dashed for baseline, red dot for
        peak. Title notes the container count so the plot reads as
        "aggregate".
        """
        if not self.data_points:
            return

        timestamps = [dp.timeline for dp in self.data_points]
        memory_mb = [dp.memory_mb for dp in self.data_points]

        plt.figure(figsize=(10, 6))
        plt.plot(timestamps, memory_mb, linewidth=2, color="#2E86AB")

        if self.baseline_memory is not None:
            plt.axhline(
                y=self.baseline_mb,
                color="green",
                linestyle="--",
                linewidth=1,
                label=f"Baseline: {self.baseline_mb:.2f} MB",
            )

        if self.peak_memory is not None:
            peak_idx = memory_mb.index(max(memory_mb))
            plt.scatter(
                [timestamps[peak_idx]],
                [self.peak_mb],
                color="red",
                s=100,
                zorder=5,
                label=f"Peak: {self.peak_mb:.2f} MB",
            )

        plt.xlabel("Time (seconds)", fontsize=12)
        plt.ylabel("Memory Usage (MB)", fontsize=12)
        plt.title(
            f"Server Memory - {len(self.container_names)} containers (sum)",
            fontsize=14,
            fontweight="bold",
        )
        plt.grid(True, alpha=0.3)
        plt.legend(loc="best")
        plt.tight_layout()

        if save_path:
            plt.savefig(save_path, dpi=150, bbox_inches="tight")
        if show:
            plt.show()
        plt.close()

    def plot_per_container(self, show: bool = False, save_path: str | None = None) -> None:
        """Render one line per container on a single chart.

        Useful for distributed DBs where the per-component memory profile
        differs (e.g., Dgraph zero stays small during alpha's heavy boot;
        NebulaGraph's storaged peaks differ from graphd's). The container
        legend entry strips a trailing ``-N`` Docker Compose suffix and any
        common ``<project>-`` prefix to keep labels short.
        """
        if not self._per_container_data:
            return

        plt.figure(figsize=(12, 7))
        for name, points in self._per_container_data.items():
            if not points:
                continue
            timestamps = [dp.timeline for dp in points]
            memory_mb = [dp.memory_mb for dp in points]
            plt.plot(timestamps, memory_mb, linewidth=1.5, label=_short_label(name))

        plt.xlabel("Time (seconds)", fontsize=12)
        plt.ylabel("Memory Usage (MB)", fontsize=12)
        plt.title(
            f"Server Memory - {len(self.container_names)} containers (individual)",
            fontsize=14,
            fontweight="bold",
        )
        plt.grid(True, alpha=0.3)
        plt.legend(loc="best", fontsize=9)
        plt.tight_layout()

        if save_path:
            plt.savefig(save_path, dpi=150, bbox_inches="tight")
        if show:
            plt.show()
        plt.close()

    def _get_per_container_memory(self) -> dict[str, int]:
        """Poll every container in parallel; missing containers report 0.

        ``container.stats(stream=False)`` is a synchronous ~2 s round-trip
        per container. Sequential polling at SF1 with 9 NebulaGraph
        containers would give a 18 s sampling cadence -- worse than nothing.
        Parallelising via a thread-per-container pool keeps the cadence
        close to the single-container case (~2 s) regardless of cluster
        size.

        Containers that don't exist (yet) raise ``docker.errors.NotFound``;
        we swallow that and report 0 for the tick. Late-booting containers
        (Dgraph alpha after bulk completes) start showing real numbers in
        the next tick after they appear.
        """

        def _read_one(name: str) -> tuple[str, int]:
            container = self.client.containers.get(name)
            stats = container.stats(stream=False)
            return name, _extract_cache_adjusted_memory(stats["memory_stats"])

        result: dict[str, int] = {}
        with ThreadPoolExecutor(max_workers=len(self.container_names)) as executor:
            futures = {executor.submit(_read_one, name): name for name in self.container_names}
            for future in futures:
                try:
                    name, mem = future.result()
                    result[name] = mem
                except Exception:
                    logger.debug("Failed to read memory for container %s", futures[future], exc_info=True)
                    result[futures[future]] = 0
        return result

    def _monitor_loop(self) -> None:
        """Poll all containers at ~1-second intervals.

        Uses ``container.stats(stream=False)`` per container in parallel.
        The streaming-stats API can't be multiplexed across containers, so
        we trade the streaming push model for a polled pull model. KeyError
        / TypeError from a partial stats payload are silently skipped (same
        defensive pattern as ``ServerMemoryMonitor``).
        """
        try:
            while self._monitoring:
                try:
                    per_container = self._get_per_container_memory()
                    current = sum(per_container.values())

                    with self._lock:
                        if self.start_time is not None:
                            elapsed = time.time() - self.start_time
                            self.data_points.append(MemoryDataPoint(timeline=elapsed, memory=current))
                            for name, mem in per_container.items():
                                self._per_container_data[name].append(MemoryDataPoint(timeline=elapsed, memory=mem))

                        if self.peak_memory is None or current > self.peak_memory:
                            self.peak_memory = current
                except (KeyError, TypeError):
                    pass

                time.sleep(1.0)
        except Exception:
            logger.debug("Multi-container memory monitor thread stopped", exc_info=True)


def _short_label(name: str) -> str:
    """Shorten a container name for the per-container plot legend.

    Strips a trailing ``-<digits>`` Docker Compose replica suffix
    (``nebula-storaged-1`` -> ``nebula-storaged``) and a leading
    ``<project>-`` prefix when one is obvious. Generic enough to handle
    Dgraph (``dgraph-alpha-graphonaut`` -> ``alpha-graphonaut``) and
    NebulaGraph (``nebula-docker-compose-graphd-1`` -> ``graphd``).
    """
    label = name
    parts = label.rsplit("-", 1)
    if len(parts) == 2 and parts[1].isdigit():
        label = parts[0]
    if label.startswith("nebula-docker-compose-"):
        label = label[len("nebula-docker-compose-") :]
    return label
