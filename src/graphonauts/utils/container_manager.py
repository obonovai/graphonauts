"""Docker compose container lifecycle for benchmark isolation.

Provides ``ContainerManager`` for the per-DB compose-file pattern: each database
has its own ``docker/<db>.compose.yml`` brought up with
``docker compose -f <path> up -d``. The manager wraps this with health-check
polling and host-cache dropping.

Separated from the measurement utilities (``TimeMonitor``,
``ServerMemoryMonitor``) so that lifecycle concerns (when/how a container is
started, restarted, healthy) stay distinct from measurement concerns (what is
recorded during the benchmark window).

**Restart protocol.** A container restart proceeds as follows:

1. The container is restarted via the Docker SDK (``container.restart()``).
2. A fixed settle period (``WAIT_AFTER_RESTART_S``) allows the container's main
   process to begin initialisation.
3. Container logs are polled at ``HEALTH_CHECK_POLL_S`` intervals for
   database-specific readiness substrings.
4. After a match, an extra ``HEALTH_CHECK_SETTLE_S`` allows background
   initialisation (recovery, cache warming) to finish.
5. The host OS page cache is dropped via a privileged Alpine sidecar so cold-cache
   benchmarks start from a true cold state.
6. Cache-adjusted container memory is polled until it stabilises. The cache
   drop transiently inflates the cgroup reading (``inactive_file`` resets while
   ``usage`` stays high); sampling the cold baseline inside that spike would
   floor the reported server-memory usage at 0.
"""

import logging
import time
from pathlib import Path
from typing import Any

import docker
from graphonauts.utils.server_memory_monitor import _extract_cache_adjusted_memory

logger = logging.getLogger(__name__)

WAIT_AFTER_RESTART_S = 3.0
HEALTH_CHECK_SETTLE_S = 2.0
HEALTH_CHECK_POLL_S = 0.5

# Post-cache-drop memory settle. ``_drop_host_caches`` resets cgroup
# ``inactive_file`` toward 0 while ``usage`` stays high, so the cache-adjusted
# reading (``usage - inactive_file``) is transiently inflated and reconverges
# over several seconds (empirically ~5-7s for RocksDB-backed engines). We poll
# until it stabilises before letting the cold baseline be sampled, capped so it
# can never hang.
MEMORY_SETTLE_POLL_S = 1.0
MEMORY_SETTLE_DELTA_MB = 20.0
MEMORY_SETTLE_STABLE_TICKS = 2
MEMORY_SETTLE_MAX_S = 20.0


class ContainerManager:
    """Manages a Docker container's lifecycle through its compose file.

    Attributes:
        compose_path: Path to the per-DB ``docker/<db>.compose.yml``.
        container_name: Container name as declared in the compose file. Used for
            log polling, stats sampling, and restart targeting.
        health_check_indicators: Log substrings that, once all observed, indicate
            the database is ready to accept connections.
        health_check_timeout: Maximum seconds to wait for readiness before raising.
    """

    def __init__(
        self,
        compose_path: Path,
        container_name: str,
        health_check_indicators: list[str] | None = None,
        health_check_timeout: float = 60.0,
    ):
        self.compose_path = compose_path
        self.container_name = container_name
        self.health_check_indicators = health_check_indicators or []
        self.health_check_timeout = health_check_timeout
        self.client: Any = docker.from_env()  # type: ignore[attr-defined]

    def restart_and_wait(self) -> None:
        """Restart container, wait for health, drop caches, settle memory.

        The final settle step is what makes cold server-memory measurable: the
        cache drop leaves the cgroup memory reading transiently inflated, so we
        wait for it to reconverge before the caller samples the cold baseline.

        Raises:
            TimeoutError: Health-check indicators did not appear within timeout.
            RuntimeError: Container entered an unexpected state.
        """
        container = self._get_container()
        restart_time = int(time.time())
        container.restart()
        time.sleep(WAIT_AFTER_RESTART_S)
        self._wait_for_healthy(container, since=restart_time)
        self._drop_host_caches()
        self._wait_for_memory_settle(container)

    def wait_for_healthy(self) -> None:
        """Block until the container's logs report all readiness indicators.

        Used by callers that did not start or restart the container themselves
        (the user typically runs ``docker compose up -d`` once) but still need
        the database to be fully booted before sampling Docker stats. Slow
        starters like Neo4j leave ``stats(stream=False)`` returning an empty
        ``memory_stats`` dict for tens of seconds after the container exists;
        without this gate the memory monitor's baseline read crashes with
        ``KeyError: 'usage'``.
        """
        self._wait_for_healthy(self._get_container())

    def _get_container(self) -> Any:
        return self.client.containers.get(self.container_name)

    def _wait_for_healthy(self, container: Any, since: int | None = None) -> None:
        start_time = time.time()

        while time.time() - start_time < self.health_check_timeout:
            try:
                container.reload()

                status = container.status
                if status not in ["running", "restarting"]:
                    raise RuntimeError(f"Container status is '{status}', expected 'running'")

                if since is not None:
                    logs = container.logs(since=since).decode("utf-8", errors="ignore")
                else:
                    logs = container.logs(tail=100).decode("utf-8", errors="ignore")

                if all(ind in logs for ind in self.health_check_indicators):
                    time.sleep(HEALTH_CHECK_SETTLE_S)
                    return

                time.sleep(HEALTH_CHECK_POLL_S)

            except docker.errors.NotFound:  # type: ignore[attr-defined]
                time.sleep(HEALTH_CHECK_POLL_S)

        raise TimeoutError(
            f"Container '{self.container_name}' did not become healthy within {self.health_check_timeout}s"
        )

    def _drop_host_caches(self) -> None:
        """Drop host page cache + dentries + inodes via privileged Alpine sidecar."""
        self.client.containers.run(
            "alpine",
            command='sh -c "echo 3 > /proc/sys/vm/drop_caches"',
            privileged=True,
            remove=True,
        )

    def _wait_for_memory_settle(self, container: Any) -> None:
        """Block until the container's cache-adjusted memory stabilises.

        The preceding ``_drop_host_caches`` resets cgroup ``inactive_file``
        toward 0 while ``usage`` stays high, so the cache-adjusted reading
        (``usage - inactive_file``) is transiently inflated and reconverges
        over several seconds. Sampling the cold baseline inside that spike
        inflates it -- and because the memory monitor's peak only ever climbs
        above baseline, the reported usage would be floored at 0.

        Polls until consecutive readings change by less than
        ``MEMORY_SETTLE_DELTA_MB`` for ``MEMORY_SETTLE_STABLE_TICKS`` ticks, or
        until ``MEMORY_SETTLE_MAX_S`` elapses -- a hard cap so a container whose
        memory never flattens cannot hang the benchmark.
        """
        start_time = time.time()
        delta_bytes = MEMORY_SETTLE_DELTA_MB * 1024 * 1024
        previous: int | None = None
        stable_ticks = 0

        while time.time() - start_time < MEMORY_SETTLE_MAX_S:
            try:
                stats = container.stats(stream=False)
                current = _extract_cache_adjusted_memory(stats["memory_stats"])
            except (KeyError, TypeError, docker.errors.NotFound):  # type: ignore[attr-defined]
                time.sleep(MEMORY_SETTLE_POLL_S)
                continue

            if previous is not None and abs(current - previous) < delta_bytes:
                stable_ticks += 1
                if stable_ticks >= MEMORY_SETTLE_STABLE_TICKS:
                    return
            else:
                stable_ticks = 0
            previous = current
            time.sleep(MEMORY_SETTLE_POLL_S)
