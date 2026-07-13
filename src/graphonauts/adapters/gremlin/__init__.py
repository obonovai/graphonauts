"""Gremlin (Apache TinkerPop) adapter -- in-memory TinkerGraph behind Gremlin Server.

Container: ``tinkerpop/gremlin-server:3.8.1`` brought up via
``docker/gremlin.compose.yml`` (WebSocket on 8182, ``g`` bound over an empty
in-memory TinkerGraph by ``docker/gremlin/conf/graphonauts-init.groovy``).
Driver: ``gremlinpython`` script client, bridged to the async harness via
``asyncio.to_thread`` (the wrapped-async exception documented in
``docs/architecture.md``, same as nebula3-python).

This is a load-only adapter; it loads the LDBC SNB graph into an in-memory
TinkerGraph following the same property-graph schema contract as the Neo4j
adapter:

* 8 PascalCase vertex labels (Person, Forum, Post, Comment, Place,
  Organisation, Tag, TagClass) -- same as Neo4j.
* 15 unified SCREAMING_SNAKE edge labels (KNOWS, HAS_CREATOR, HAS_TAG,
  IS_LOCATED_IN, ...) -- same as Neo4j's relationship types, NOT ArangoDB's
  split snake_case collections.
* camelCase property names; dates stored as ISO-8601 strings byte-identical
  to the ArangoDB store (``YYYY-MM-DDTHH:MM:SS.sssZ``, ``birthday`` as
  ``YYYY-MM-DD``) because TinkerPop has no portable date constructor, so
  ISO-string comparison (``P.gte('2010-06-01')``) is the portable form.
* LDBC ``id`` is a regular vertex property backed by a TinkerGraph index,
  NOT the element id: LDBC ids collide across labels (Person 933 and
  Post 933 coexist), so lookups use ``g.V().has('Label','id',933)``.

TinkerGraph is in-memory: data is volatile by design and a container restart
requires re-running ``uv run graphonauts load gremlin`` (a few minutes, see
``docs/loading/gremlin.md``). The ``benchmark`` surface is out of scope
for this adapter (no ``queries.py``), and ``verify`` is unsupported (its count
sweep OOM-kills the in-memory graph): it exists for load only.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="gremlin",
    compose_path=PROJECT_ROOT / "docker" / "gremlin.compose.yml",
    container_name="gremlin-graphonaut",
    health_check_indicators=[
        "Channel started at port 8182",
    ],
    health_check_timeout=120.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

# Path inside the gremlin-server container where the SF1 bind mount lands
# (same mount target as the Neo4j compose). The loader's server-side Groovy
# scripts read the CSVs from here.
CONTAINER_IMPORT_PATH = "/var/lib/snb/raw"

CSV_VARIANT: str = "CsvCompositeMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant the Groovy load scripts read.

The composite ISO-8601 archive shared by the other composite-layout engines
(Neo4j, Memgraph, ArangoDB, OrientDB, NebulaGraph), so one archive download
serves them all. Date columns arrive as ISO-8601 strings; the load scripts
rewrite the ``+0000`` UTC offset to a ``Z`` suffix on ingest (see
``_shared/schema.py``), staying byte-identical to the ArangoDB store's
``_iso_zulu`` output.
"""

GREMLIN_URL: str = "ws://localhost:8182/gremlin"
"""WebSocket endpoint published by docker/gremlin.compose.yml.

Standard Gremlin Server WebSocket endpoint (traversal source ``g``).
"""

TRAVERSAL_SOURCE: str = "g"
"""TraversalSource bound by docker/gremlin/conf/graphonauts-init.groovy."""

CLIENTS: dict[str, str] = {
    "gremlin_python_wrapped_async": "graphonauts.adapters.gremlin.gremlin_python_wrapped_async.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module."""

DEFAULT_CLIENT: str = "gremlin_python_wrapped_async"
"""The only client for this adapter (load surface)."""
