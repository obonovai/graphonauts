"""Per-process memory monitor for the Python client side of a benchmark.

This module's ``ClientMemoryMonitor`` is the client-side counterpart to
``ServerMemoryMonitor``. The two-mode benchmark methodology (see
docs/measurement/client-memory.md) distinguishes server-only measurements
(engine performance) from server+client measurements (real Python-application
experience). Server memory is tracked via
the Docker stats API; client memory is the resident set size (RSS) of the
Python process running the benchmark client.

**Measurement approach.** ``psutil.Process.memory_info().rss`` is polled in a
background daemon thread at fixed intervals. RSS reflects all memory that the
Python interpreter currently has resident in physical RAM --- including
deserialized result rows, ORM-instantiated objects, driver buffers, and the
interpreter itself. This is the metric that captures OGM hydration cost and
client-side row materialisation cost, which are the variables of interest for
the OGM-vs-raw and sync-vs-async comparisons.

**Why poll rather than peak-tracking via ``resource.getrusage``.** ``getrusage``
returns the process's lifetime peak RSS, which conflates all prior allocations
with the query under measurement. A polled timeline lets the benchmark runner
isolate the memory delta attributable to a single cold query.

**Interface parity with ``ServerMemoryMonitor``.** ``start()``, ``stop()``,
``baseline_mb``, ``peak_mb``, ``memory_usage_mb``, and ``data_points`` mirror
the server-side monitor so the benchmark runner can treat them uniformly.

**Process target.** The default is the current process (``os.getpid()``), which
is the typical case when the monitor is instantiated inside a cold-query
subprocess. An explicit ``pid`` can be passed to monitor a different process.

Usage::

    with ClientMemoryMonitor() as mm:
        await client.afetch(query)
    print(f"Peak: {mm.peak_mb:.2f}MB, Delta: {mm.memory_usage_mb:.2f}MB")
"""

import logging
import os
import threading
import time
from dataclasses import dataclass

import matplotlib.pyplot as plt
import psutil

logger = logging.getLogger(__name__)

MONITOR_JOIN_TIMEOUT_S = 1.0
POLL_INTERVAL_S = 0.05


@dataclass
class MemoryDataPoint:
    """A single client-process memory sample relative to monitoring start."""

    timeline: float
    memory: int

    @property
    def memory_mb(self) -> float:
        return self.memory / (1024 * 1024)


class ClientMemoryMonitor:
    """Per-process RSS monitor for the Python client side of a benchmark.

    Samples ``psutil.Process(pid).memory_info().rss`` in a background daemon
    thread at ``POLL_INTERVAL_S`` (default 50 ms). Tracks baseline (at start)
    and peak (over the monitoring window). Designed as a context manager so
    that cold-query subprocesses can wrap their query call directly.
    """

    def __init__(self, pid: int | None = None) -> None:
        self.pid = pid if pid is not None else os.getpid()
        self.process = psutil.Process(self.pid)

        self.baseline_memory: int | None = None
        self.peak_memory: int | None = None

        self.data_points: list[MemoryDataPoint] = []
        self.start_time: float | None = None

        self._monitoring = False
        self._monitor_thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def __enter__(self) -> "ClientMemoryMonitor":
        self.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:  # type: ignore[no-untyped-def]
        self.stop()

    def __repr__(self) -> str:
        return (
            f"ClientMemoryMonitor(pid={self.pid}, "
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
        """Take baseline reading and start the polling thread."""
        self.start_time = time.time()
        self.baseline_memory = self._get_rss()
        self.peak_memory = self.baseline_memory
        self.data_points = [MemoryDataPoint(timeline=0.0, memory=self.baseline_memory)]

        self._monitoring = True
        self._monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()

    def stop(self) -> None:
        """Stop polling and record a final RSS sample."""
        self._monitoring = False
        if self._monitor_thread is not None:
            self._monitor_thread.join(timeout=MONITOR_JOIN_TIMEOUT_S)

        final_memory = self._get_rss()
        with self._lock:
            if self.peak_memory is None or final_memory > self.peak_memory:
                self.peak_memory = final_memory

            if self.start_time is not None:
                elapsed = time.time() - self.start_time
                self.data_points.append(MemoryDataPoint(timeline=elapsed, memory=final_memory))

    def plot(self, show: bool = False, save_path: str | None = None) -> None:
        """Render the client-process RSS timeline as a matplotlib line chart.

        Mirrors ``ServerMemoryMonitor.plot``: same shape (baseline dashed
        line, peak marker, time axis in seconds) so a downstream analyst
        comparing a server-mode and a client-mode run sees visually
        consistent plots side-by-side.
        """
        if not self.data_points:
            return

        timestamps = [dp.timeline for dp in self.data_points]
        memory_mb = [dp.memory_mb for dp in self.data_points]

        plt.figure(figsize=(10, 6))
        plt.plot(timestamps, memory_mb, linewidth=2, color="#A23B72")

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
        plt.title(f"Client Memory - pid {self.pid}", fontsize=14, fontweight="bold")
        plt.grid(True, alpha=0.3)
        plt.legend(loc="best")
        plt.tight_layout()

        if save_path:
            plt.savefig(save_path, dpi=150, bbox_inches="tight")
        if show:
            plt.show()
        plt.close()

    def _get_rss(self) -> int:
        return int(self.process.memory_info().rss)

    def _monitor_loop(self) -> None:
        try:
            while self._monitoring:
                try:
                    current = self._get_rss()
                    with self._lock:
                        if self.start_time is not None:
                            elapsed = time.time() - self.start_time
                            self.data_points.append(MemoryDataPoint(timeline=elapsed, memory=current))

                        if self.peak_memory is None or current > self.peak_memory:
                            self.peak_memory = current
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    break
                time.sleep(POLL_INTERVAL_S)
        except Exception:
            logger.debug("Client memory monitor thread stopped", exc_info=True)
