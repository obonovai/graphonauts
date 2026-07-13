"""PostgreSQL adapter -- relational reference baseline for the project.

Container: ``postgres:17-alpine`` brought up via ``docker/postgres.compose.yml``.
Driver: ``asyncpg`` (binary libpq protocol, async).

Postgres is a single relational reference baseline, not a subject of study:
one adapter, one loading path, one row in each headline matrix (see
docs/loading/postgres.md). There is no Postgres OGM tier and no
sync-vs-async deep dive.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="postgres",
    compose_path=PROJECT_ROOT / "docker" / "postgres.compose.yml",
    container_name="postgres-graphonaut",
    health_check_indicators=[
        "database system is ready to accept connections",
    ],
    health_check_timeout=60.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

CSV_VARIANT: str = "CsvMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant Postgres loads from.

ISO date strings parse natively into ``TIMESTAMP WITH TIME ZONE`` / ``DATE``
columns via ``COPY``. The schema therefore stores real Postgres date types
(not ``BIGINT``), so range queries and date functions work directly without
``to_timestamp()`` conversion at query time.
"""

CLIENTS: dict[str, str] = {
    "asyncpg": "graphonauts.adapters.postgres.asyncpg.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module. Load and verify never consult the registry because they operate
per-DB and use whichever client the framework discovers for the default
slug. Additional entries are appended as new client adapters are added in
subdirectories under this package."""

DEFAULT_CLIENT: str = "asyncpg"
"""Slug used by the benchmark command when ``--client`` is omitted.

Defaults to the ``asyncpg`` client, the only client this adapter ships, so
existing usage stays backward compatible. The value is editable when a
different client becomes the recommended headline default for the
database."""
