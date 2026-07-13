"""Dgraph adapter -- gRPC + native ``dgraph bulk`` ETL.

Containers: ``dgraph zero`` + ``dgraph alpha`` (image ``dgraph/dgraph:v25.3.0``)
brought up via ``docker/dgraph.compose.yml``. Only ``zero`` starts with
``docker compose up -d``; ``alpha`` is profile-gated (``--profile runtime``)
because ``dgraph bulk`` requires alpha to NOT be running while the posting
list directory is generated. The loader runs bulk inside zero, then brings
alpha up under the runtime profile so it serves queries against the
just-generated ``p`` directory.

Driver: ``pydgraph`` 25.2.x consumed through its native-async surface
(``AsyncDgraphClient`` / ``AsyncDgraphClientStub`` / ``AsyncTxn``, all over
``grpc.aio``). The ``DgraphClient`` in ``client.py`` calls the async API
directly -- no ``asyncio.to_thread`` bridge and no per-RPC thread switch.
The loader continues to ingest via ``docker exec dgraph bulk`` because
pydgraph has no equivalent: bulk is an offline, single-pass posting-list
builder against a non-running alpha, not an online RPC.

The framework's ``MultiServerMemoryMonitor`` aggregates memory across
zero + alpha so the load metric correctly accounts for alpha's startup
footprint after bulk completes (alpha boots into a populated state, which
allocates posting list buffers proportional to the dataset).

The driver-comparison axis of this project also ships a sync client over
``pydgraph.DgraphClient`` (the still-shipped synchronous surface) alongside
this async one; that variant lives in its own ``pydgraph_sync`` subpackage
rather than replacing the file here.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

config = DatabaseConfig(
    name="dgraph",
    compose_path=PROJECT_ROOT / "docker" / "dgraph.compose.yml",
    # zero is the user-started "primary"; alpha is brought up by the loader
    # post-bulk. Both are monitored as a sum via ``MultiServerMemoryMonitor``.
    container_name=["dgraph-zero-graphonaut", "dgraph-alpha-graphonaut"],
    health_check_indicators=[
        # Fires when zero wins its single-node Raft election and is ready to
        # hand out UIDs -- the gate ``dgraph bulk`` actually needs.
        "leader, updating leases",
    ],
    health_check_timeout=120.0,
)

DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Filesystem path on the host where SF1 archives are extracted."""

CSV_VARIANT: str = "CsvMergeForeign-StringDateFormatter"
"""LDBC SNB Interactive v1 archive variant Dgraph loads from.

Same archive as Postgres. ``StringDateFormatter`` ships ISO-8601 datetime
strings (e.g. ``2010-02-14T15:32:10.447+0000``); the loader normalises the
``+HHMM`` offset to ``+HH:MM`` so Dgraph's strict RFC 3339 datetime parser
accepts it. ``CsvMergeForeign`` keeps Person's multi-valued ``email`` and
``language`` in separate junction CSVs (``person_email_emailaddress_0_0.csv``
/ ``person_speaks_language_0_0.csv``) -- the loader makes one extra pass
per junction file emitting one repeated-predicate triple per row, which
matches Dgraph's encoding for ``[string]`` lists.
"""

# ---------------------------------------------------------------------------
# Container names broken out for the loader. ``container_name`` in the
# DatabaseConfig is the list-form for monitoring; the loader needs the
# individual names to docker-exec, docker-cp, and bring alpha up.
# ---------------------------------------------------------------------------

ZERO_CONTAINER: str = "dgraph-zero-graphonaut"
ALPHA_CONTAINER: str = "dgraph-alpha-graphonaut"

ALPHA_HEALTH_INDICATORS: list[str] = [
    # Alpha's gRPC listener bind log. After this fires, pydgraph can connect.
    "gRPC server started",
]

CLIENTS: dict[str, str] = {
    "pydgraph_async": "graphonauts.adapters.dgraph.pydgraph_async.client",
    "pydgraph_sync": "graphonauts.adapters.dgraph.pydgraph_sync.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module. Load and verify never consult the registry because they operate
per-DB and use whichever client the framework discovers for the default
slug. Each entry corresponds to a client adapter in its own subpackage
under this package."""

DEFAULT_CLIENT: str = "pydgraph_async"
"""Slug used by the benchmark command when ``--client`` is omitted.

Defaults to the native-async pydgraph client; the ``pydgraph_sync`` variant
is also registered above and is selectable via ``--client pydgraph_sync``."""
