"""Neo4j adapter -- the most-mature graph DB in scope.

Container: ``neo4j:5.26.6-community`` (with APOC plugin) brought up via
``docker/neo4j.compose.yml``.
Driver: official ``neo4j`` Python driver. Ships three clients: a raw async
client (``neo4j_async``), a raw sync client (``neo4j_sync``), and the
``neomodel`` OGM.

Loading uses Cypher ``LOAD CSV`` against bind-mounted SF1 CSVs (see
``docs/loading/neo4j.md`` for the trade-off vs ``neo4j-admin database
import``). Per-DB CSV variant: ``CsvCompositeMergeForeign-StringDateFormatter``,
shared with the other property-graph adapters (Memgraph, ArangoDB, OrientDB,
NebulaGraph, Gremlin) so one archive download serves them all.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="neo4j",
    compose_path=PROJECT_ROOT / "docker" / "neo4j.compose.yml",
    container_name="neo4j-graphonaut",
    health_check_indicators=[
        "Started.",
        "Bolt enabled on",
    ],
    health_check_timeout=180.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

# Path inside the Neo4j container where the import volume is mounted.
# Used to construct LOAD CSV ``file:///`` URIs that resolve against
# server.directories.import. Mounted outside /var/lib/neo4j/ so the
# container's startup chown sweep doesn't fail on a read-only bind mount;
# the compose file points server.directories.import at this same location.
CONTAINER_IMPORT_PATH = "/var/lib/snb/raw"

CSV_VARIANT: str = "CsvCompositeMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant Neo4j loads from.

``LOAD CSV`` reads everything as strings. The archive ships ISO-8601 dates, so
the loader parses them straight into native Neo4j temporals with no conversion:
timestamps via ``datetime(row.creationDate)`` and ``birthday`` (a calendar date)
via ``date(row.birthday)``. Neo4j's ``datetime()`` / ``date()`` accept the
archive's ``...+0000`` offset and ``YYYY-MM-DD`` forms directly. Storing native
``DateTime`` / ``Date`` lets idiomatic ``datetime('...')`` / ``date('...')``
predicates match, which is what SQL->Cypher translation naturally produces.
Integer-year fields (``classYear``, ``workFrom``) stay ``Long`` since Postgres
stores them as ``INTEGER`` too. The Composite variant keeps ``email`` /
``language`` inline as semicolon-joined columns, split into Cypher lists on load.
"""

CLIENTS: dict[str, str] = {
    "neo4j_async": "graphonauts.adapters.neo4j.neo4j_async.client",
    "neo4j_sync": "graphonauts.adapters.neo4j.neo4j_sync.client",
    "neomodel": "graphonauts.adapters.neo4j.neomodel.client",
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

Defaults to the raw async client so existing usage stays backward
compatible. The value is editable when a different client becomes the
recommended headline default for the database."""
