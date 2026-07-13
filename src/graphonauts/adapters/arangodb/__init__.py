"""ArangoDB adapter -- HTTP REST + native bulk import.

Container: ``arangodb:3.12`` brought up via ``docker/arangodb.compose.yml``.
Driver: ``python-arango-async`` (native ``async/await`` over ``aiohttp``).

ArangoDB is a multi-model database; LDBC SNB Interactive v1 maps onto the
property-graph subset using **document collections** for vertices and **edge
collections** for relationships, glued together by a named graph. The native
ETL path is the ``/_api/import`` endpoint; the loader reaches it through the
``arangoimport`` CLI (``python-arango-async``'s ``Collection.import_bulk()``
is a thin async wrapper over the same endpoint). No client-side ORM and no
``MATCH`` lookups are needed: deterministic ``_key`` values built from LDBC
SNB integer IDs let edges reference their endpoints by composed ``_id``
directly.

Alongside the default async client, this adapter ships a dedicated sync
client (``python-arango``) and a hand-rolled pydantic OGM on top of
``python-arango-async``; see the ``CLIENTS`` registry below and
docs/architecture.md ("Clients per database").
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="arangodb",
    compose_path=PROJECT_ROOT / "docker" / "arangodb.compose.yml",
    container_name="arangodb-graphonaut",
    health_check_indicators=[
        "is ready for business",
    ],
    health_check_timeout=120.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

CSV_VARIANT: str = "CsvCompositeMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant ArangoDB loads from.

Same as Neo4j and Memgraph. ArangoDB has no native date type, so its idiom is
an ISO-8601 string: the archive's ISO datetimes are stored directly (only the
``+0000`` offset is rewritten to ArangoDB's canonical ``Z`` form, which its
``DATE_TIMESTAMP`` accepts -- see ``load._iso_zulu``), and ``birthday`` is stored
verbatim as ``YYYY-MM-DD``. The multi-valued person properties (email, language)
merged into ``person_0_0.csv`` as semicolon-separated lists become native JSON
arrays on the Person document via ``str.split(';')`` in Python.
"""

CLIENTS: dict[str, str] = {
    "python_arango_async": "graphonauts.adapters.arangodb.python_arango_async.client",
    "python_arango_async_pydantic": "graphonauts.adapters.arangodb.python_arango_async_pydantic.client",
    "python_arango": "graphonauts.adapters.arangodb.python_arango.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module. Load and verify never consult the registry because they operate
per-DB and use whichever client the framework discovers for the default
slug. Each entry maps to a client adapter subpackage under this package."""

DEFAULT_CLIENT: str = "python_arango_async"
"""Slug used by the benchmark command when ``--client`` is omitted.

Defaults to the raw ``python_arango_async`` client so existing usage stays
backward compatible. The value is editable when a different client becomes
the recommended headline default for the database."""
