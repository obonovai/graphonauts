"""OrientDB adapter -- multi-model graph DB, ingest via ``aioorient`` bulk SQL.

Container: ``orientdb:3.2`` brought up via ``docker/orientdb.compose.yml``.
Driver: ``aioorient`` (project author's own async binary-protocol client,
published on PyPI). Four clients ship and register for this database: the
``aioorient`` binary client (the default), the ``pyorientdb`` sync client,
the ``aiohttp_rest`` REST client, and the ``aioorient_ogm`` OGM client (see
docs/loading/orientdb.md).

The loader drives ingest directly from Python over the binary
protocol. Vertex inserts ship as multi-row ``INSERT INTO X (cols) VALUES
(...), (...), ...`` statements that return the server-assigned RIDs;
edges then resolve their endpoints against an in-memory ``id -> RID`` map
and ship as ``BEGIN; CREATE EDGE FROM #X:Y TO #A:B SET ...; ...; COMMIT
RETRY 100;`` scripts. The compose file's
``-DridBag.embeddedToSbtreeBonsaiThreshold=-1`` setting forces every
edge's adjacency list into SBTreeBonsai storage, which removes the
vertex-MVCC-version conflict that otherwise serialises edge writes
sharing a hub vertex; ``COMMIT RETRY`` then absorbs residual SBTree page
contention cheaply on the server side.

This loader replaced an earlier OETL pipeline approach. The LDBC SNB
workload's hub-heavy edge files (``forum_hasMember``, ``comment_hasTag``)
saturate OETL's per-row parallel workers on contention regardless of
pipeline tuning. The Python-driven path skips the per-row Java overhead
and -- because the RID map captures inserts inline -- avoids the
per-edge index probe that made OETL's ``edge`` transformer expensive at
Comment scale.

The PK index is declared before load: ``UNIQUE_HASH_INDEX`` on every
vertex ``id`` is created upfront in the schema DDL phase. The bulk loader
does not itself probe these indexes (the in-memory RID map serves that
role) but they remain required for the verify queries' point lookups and
any client adapter that filters by ``id``.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="orientdb",
    compose_path=PROJECT_ROOT / "docker" / "orientdb.compose.yml",
    container_name="orientdb-graphonaut",
    # OrientDB's Java server emits no reliable "ready" log line, so the
    # compose-level TCP healthcheck on port 2424 is the source of truth and
    # this list stays empty (ContainerManager falls back to Docker's reported
    # health status when no log indicators are configured).
    health_check_indicators=[],
    # JVM startup on a cold container plus disk-based class catalogue init
    # is comfortably under three minutes; matches Memgraph's timeout.
    health_check_timeout=180.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

CSV_VARIANT: str = "CsvCompositeMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant the OrientDB adapter loads from.

Same archive Neo4j and Memgraph use. The ISO-8601 timestamps are parsed into
Python ``datetime`` / ``date`` objects in the per-row transform and stored as
OrientDB native ``DATETIME`` / ``DATE`` via aioorient's typed-parameter encoder
(the container runs ``TZ=UTC`` so the timezone-naive ``DATETIME`` is unambiguous).
The composite variant also merges Person's multi-valued ``email`` and
``language`` columns into ``person_0_0.csv`` as semicolon-separated strings,
which the Person transform splits back into Python lists for direct round-trip
into ``EMBEDDEDLIST STRING`` storage."""

CLIENTS: dict[str, str] = {
    "aioorient": "graphonauts.adapters.orientdb.aioorient.client",
    "aiohttp_rest": "graphonauts.adapters.orientdb.aiohttp_rest.client",
    "aioorient_ogm": "graphonauts.adapters.orientdb.aioorient_ogm.client",
    "pyorientdb": "graphonauts.adapters.orientdb.pyorientdb.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module. Load and verify never consult the registry because they operate
per-DB and use whichever client the framework discovers for the default
slug. Each client adapter lives in its own subdirectory under this
package."""

DEFAULT_CLIENT: str = "aioorient"
"""Slug used by the benchmark command when ``--client`` is omitted.

Defaults to the ``aioorient`` binary client. The value is editable when a
different client becomes the recommended headline default for the
database."""
