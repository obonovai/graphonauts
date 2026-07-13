"""Configuration dataclass for Docker-based database container management.

Each adapter package exposes a ``config: DatabaseConfig`` instance describing
how the framework should bring up, restart, and health-check the underlying
container. Each adapter has a per-DB compose file brought up via
``docker compose -f <db-compose> up -d`` (see docs/architecture.md); this
dataclass carries the path to that compose file alongside the operational
parameters.

Single-container databases set ``container_name`` to a string; distributed
databases (e.g. NebulaGraph) set it to a list of container names.
"""

from dataclasses import dataclass
from pathlib import Path


@dataclass
class DatabaseConfig:
    """Operational configuration for a Docker-containerised database.

    Attributes:
        name: Short identifier (``"postgres"``, ``"neo4j"``, ...). Used in CLI
            output, result paths, and the ``DB_MODULES`` registry.
        compose_path: Absolute path to the per-DB ``docker/<db>.compose.yml``.
        container_name: Container name from the compose file (str), or list of
            names for distributed deployments.
        health_check_indicators: Log substrings indicating database readiness;
            all must be observed before the runner proceeds.
        health_check_timeout: Maximum seconds to wait for readiness.
    """

    name: str
    compose_path: Path
    container_name: str | list[str]
    health_check_indicators: list[str]
    health_check_timeout: float = 60.0
