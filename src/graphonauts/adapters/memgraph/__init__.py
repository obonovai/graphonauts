"""Memgraph adapter -- in-memory graph DB, Bolt-protocol-compatible with Neo4j.

Container: ``memgraph/memgraph:latest`` brought up via ``docker/memgraph.compose.yml``.
Driver: Neo4j async driver (Memgraph speaks Bolt; same library as the Neo4j
adapter, just with ``auth=None`` and a different port). Alongside that
``neo4j_async`` client, dedicated ``pymgclient`` (raw Bolt over the official C
library) and ``gqlalchemy`` (OGM atop pymgclient) clients ship in this adapter;
see docs/architecture.md for the client-per-driver pattern.

Loading uses server-side ``LOAD CSV`` with ``USING PERIODIC COMMIT n`` (see
load.py and docs/loading/memgraph.md). Memgraph's ``LOAD CSV`` reads the
bind-mounted CSVs directly from disk, so per-row data never crosses Bolt;
``USING PERIODIC COMMIT n`` chunks the transaction every ``n`` rows. Memgraph
supports both this directive and ``CALL { ... } IN TRANSACTIONS``; the loader
uses the directive because it reads more simply. Memgraph's in-memory storage
gets a ``FREE MEMORY`` call between entity loads so the cumulative ingest
doesn't exhaust RAM, and a final ``CREATE SNAPSHOT`` persists the loaded graph
across container restarts.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="memgraph",
    compose_path=PROJECT_ROOT / "docker" / "memgraph.compose.yml",
    container_name="memgraph-graphonaut",
    health_check_indicators=[
        "Bolt server is fully armed and operational",
    ],
    health_check_timeout=180.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

CONTAINER_IMPORT_PATH = "/var/lib/snb/raw"
"""Path inside the Memgraph container where the host's ``data/raw`` is bind-mounted.

Memgraph's ``LOAD CSV`` accepts a plain absolute filesystem path (no
``file:///`` prefix or import-dir-relative resolution like Neo4j). The path
is read directly by the engine; staying outside ``/var/lib/memgraph`` keeps
the entrypoint chown sweep from tripping on a read-only bind mount.
"""

CSV_VARIANT: str = "CsvCompositeMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant Memgraph loads from.

Same as Neo4j: ISO-8601 date strings parse straight into native ``DateTime`` /
``Date`` via ``datetime(row.creationDate)`` / ``date(row.birthday)`` (Memgraph
3.11 accepts the archive's ``+0000`` offset directly). The multi-valued person
properties (email, language) merged into person_0_0.csv as semicolon-separated
lists become Cypher list properties on Person nodes via ``split(row.email, ';')``.
"""

CLIENTS: dict[str, str] = {
    "neo4j_async": "graphonauts.adapters.memgraph.neo4j_async.client",
    "pymgclient": "graphonauts.adapters.memgraph.pymgclient.client",
    "gqlalchemy": "graphonauts.adapters.memgraph.gqlalchemy.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module. Load and verify never consult the registry because they operate
per-DB and use whichever client the framework discovers for the default
slug. Additional entries are appended as new client adapters land in
subdirectories under this package."""

DEFAULT_CLIENT: str = "neo4j_async"
"""Slug used by the benchmark command when ``--client`` is omitted.

Defaults to the ``neo4j_async`` Bolt client so existing usage stays backward
compatible. The value is editable when a different client becomes the
recommended headline default for the database."""
