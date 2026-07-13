"""NebulaGraph adapter -- nGQL over a 9-container distributed cluster.

NebulaGraph splits its cluster into three service tiers, each running with three
replicas in this project: ``metad`` owns the cluster catalog and partition
assignments, ``storaged`` holds the actual partitioned vertex / edge data, and
``graphd`` is the stateless query entry point that parses nGQL and dispatches
RPCs to storaged. A console sidecar runs ``ADD HOSTS`` after graphd0 binds, a
v3.0+ requirement without which storaged hosts stay registered-but-unassignable
and every read or write fails with ``Storage Error: part not found``.

The 9-container layout reuses ``MultiServerMemoryMonitor`` (the Dgraph
adapter also uses it for the zero+alpha pair) -- the monitor sums
cache-adjusted memory across all listed containers at ~1 Hz with parallel
docker stats reads, so the peak / baseline / delta on the LoadResult is a
true cluster-wide footprint, not just one node.

Loading goes through ``nebula-importer`` (see docs/loading/nebulagraph.md), a
Go binary that reads the LDBC CSVs over a bind mount, performs the schema DDL
itself via the
``manager.hooks.before`` block in the generated YAML, then streams inserts to
graphd over the docker-internal network. Because NebulaGraph's space is an
async resource (``CREATE SPACE`` returns immediately but is not usable until
heartbeat propagation completes), the YAML inserts a ``wait: 20s`` between the
DDL hook and the ingest phase. The importer is profile-gated in the compose
file (``profiles: ["importer"]``), mirroring the Dgraph alpha-as-profile pattern
so the cluster can be started cleanly first and the load is a separate,
explicit step under the loader's control.

Vertex IDs (VIDs) live in a single namespace across all tags in a space -- a
NebulaGraph property unlike Neo4j labels or ArangoDB collections, where each
collection has its own keyspace. LDBC SNB hands out integer IDs that are
unique within each entity type but can theoretically collide across types
(Person.id and Forum.id are independent counters). To eliminate ambiguity,
the importer's ``concatItems: ["<entity>_", <column>]`` builds VIDs like
``person_<id>``, ``forum_<id>``, ``post_<id>``, etc.; the space is declared
with ``vid_type=FIXED_STRING(32)`` so the longest prefixed VID
(``comment_<seven_digit_id>`` ~ 15 bytes) fits comfortably.

This adapter ships two NebulaGraph clients: the official ``nebula3-python``
(sync only -- no native async API ships and no maintained third-party port
exists) and the wrapped-async variant that this project includes as the
single documented exception to "sync stays sync, async stays async". The
load adapter uses ``nebula3-python`` directly wrapped with
``asyncio.to_thread`` inside ``client.py`` because the load command is
async; the explicit wrapped-async benchmark client is the
``nebula3_wrapped_async`` entry in ``CLIENTS``.
"""

from pathlib import Path

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import PROJECT_ROOT

# ---------------------------------------------------------------------------
# Container layout -- 9 cluster nodes monitored as one aggregate. The console
# and importer containers are deliberately excluded: console is a one-shot
# bootstrap (``ADD HOSTS`` then ``tail -f /dev/null``) whose footprint never
# changes, and importer is profile-gated so it only exists during the load
# phase itself (its memory ends up reflected in graphd / storaged as the data
# lands). Including either would skew the baseline / peak read.
# ---------------------------------------------------------------------------

METAD_CONTAINERS: list[str] = [
    "nebulagraph-metad0-graphonaut",
    "nebulagraph-metad1-graphonaut",
    "nebulagraph-metad2-graphonaut",
]
STORAGED_CONTAINERS: list[str] = [
    "nebulagraph-storaged0-graphonaut",
    "nebulagraph-storaged1-graphonaut",
    "nebulagraph-storaged2-graphonaut",
]
GRAPHD_CONTAINERS: list[str] = [
    "nebulagraph-graphd0-graphonaut",
    "nebulagraph-graphd1-graphonaut",
    "nebulagraph-graphd2-graphonaut",
]
# The console (``nebulagraph-console-graphonaut``) and importer
# (``nebulagraph-importer-graphonaut``) containers are intentionally omitted
# here per the exclusion rationale above.

CLUSTER_CONTAINERS: list[str] = [
    *METAD_CONTAINERS,
    *STORAGED_CONTAINERS,
    *GRAPHD_CONTAINERS,
]

config = DatabaseConfig(
    name="nebulagraph",
    compose_path=PROJECT_ROOT / "docker" / "nebulagraph.compose.yml",
    container_name=CLUSTER_CONTAINERS,
    # No log indicator -- compose-level HTTP /status healthchecks are the real
    # gate, and the loader's own ``SHOW HOSTS`` poll confirms storaged readiness
    # at the application layer before issuing DDL. Empty list means
    # ``ContainerManager.wait_for_healthy()`` passes as soon as graphd0 is in
    # the ``running`` Docker state, which is sufficient for the monitor's
    # baseline read; everything load-relevant is checked further in the loader.
    health_check_indicators=[],
    # Graphd starts fast but the full cluster (metad election + storaged
    # registration + console ``ADD HOSTS`` retry loop) takes longer; a generous
    # 300s timeout absorbs all of that on first boot from cold volumes.
    health_check_timeout=300.0,
)

# ---------------------------------------------------------------------------
# CSV variant -- shared with Neo4j / Memgraph / ArangoDB / OrientDB. The
# composite-merged FK layout keeps each junction CSV self-contained with its
# src and dst columns side-by-side, which slots cleanly into the importer's
# ``src.id.index`` / ``dst.id.index`` mapping. ``StringDateFormatter`` emits
# ISO-8601 datetimes; NebulaGraph's ``DATETIME`` is timezone-naive and rejects
# the archive's ``+0000`` offset, so the loader stages offset-stripped copies of
# the temporal CSVs (see ``STAGED_HOST_ROOT``) before the importer runs.
# ---------------------------------------------------------------------------

CSV_VARIANT: str = "CsvCompositeMergeForeign-StringDateFormatter"
DATA_RAW_PATH: Path = PROJECT_ROOT / "data" / "raw"
"""Host-side LDBC archive root. Bind-mounted at ``/data/raw`` inside the importer."""

DATASET_HOST_ROOT: Path = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"
"""Host-side directory the user extracts the SF1 archive into."""

DATASET_CONTAINER_ROOT: str = f"/data/raw/sf1/social_network-sf1-{CSV_VARIANT}"
"""Same dataset path as seen from inside the importer container."""

# ---------------------------------------------------------------------------
# Generated importer YAML path -- written by the loader at ``aload()`` time,
# read by the importer container via the ``./nebulagraph-importer:/import:ro``
# bind mount declared in the compose file.
# ---------------------------------------------------------------------------

IMPORTER_CONFIG_HOST_DIR: Path = PROJECT_ROOT / "docker" / "nebulagraph-importer"
IMPORTER_CONFIG_HOST_PATH: Path = IMPORTER_CONFIG_HOST_DIR / "config.yaml"

# ---------------------------------------------------------------------------
# Staged temporal CSVs. NebulaGraph's DATETIME rejects the archive's ``+0000``
# offset and nebula-importer cannot transform a value, so the loader writes
# offset-stripped copies of the temporal-bearing CSVs here before ingest. This
# directory lives *under* the importer config dir, so the existing
# ``./nebulagraph-importer:/import:ro`` bind mount already exposes it at
# ``/import/staged`` inside the importer -- no compose change needed.
# ---------------------------------------------------------------------------

STAGED_HOST_ROOT: Path = IMPORTER_CONFIG_HOST_DIR / "staged"
"""Host-side directory the loader writes offset-stripped temporal CSVs into."""

STAGED_CONTAINER_ROOT: str = "/import/staged"
"""Same staged directory as seen from inside the importer container."""

# ---------------------------------------------------------------------------
# Space / connection settings. ``partition_num=24`` gives 8 partitions per
# storaged on a 3-replica cluster, comfortably inside NebulaGraph's
# "5-10 per storaged" guidance. ``replica_factor=1`` keeps each partition
# single-copy -- benchmark numbers reflect engine work, not Raft fan-out.
# ---------------------------------------------------------------------------

SPACE_NAME: str = "ldbc_snb"
PARTITION_NUM: int = 24
REPLICA_FACTOR: int = 1
VID_FIXED_STRING_BYTES: int = 32

GRAPHD_HOST: str = "127.0.0.1"
GRAPHD_PORT: int = 9669
USERNAME: str = "root"
PASSWORD: str = "nebula"

# Inside-the-docker-network address(es) the importer uses; the loader runs on
# the host and connects to graphd0 via the published host port instead. Both
# views target the same cluster.
GRAPHD_CONTAINER_ADDRESSES: list[str] = [
    "graphd0:9669",
    "graphd1:9669",
    "graphd2:9669",
]

CLIENTS: dict[str, str] = {
    "nebula3_sync": "graphonauts.adapters.nebulagraph.nebula3_sync.client",
    "nebula3_wrapped_async": "graphonauts.adapters.nebulagraph.nebula3_wrapped_async.client",
}
"""Registry of client adapters available for this database.

Maps each client slug to the importable module path of its ``*Client``
class. ``commands/_common.get_client(db_name, client_name=None)`` resolves
``client_name or DEFAULT_CLIENT`` against this dict and imports the named
module. Load and verify never consult the registry because they operate
per-DB and use whichever client the framework discovers for the default
slug.

NebulaGraph has only one Python client library in scope:
``nebula3-python``. The official package ships a synchronous Thrift
surface only -- no native async API and no maintained third-party
async port -- so this project exposes both surfaces against the same
library to make the wrapping cost an observable benchmark quantity:

* ``nebula3_sync`` -- the native sync surface, calling the Thrift
  client directly with no event-loop bridge. Declares
  ``api_style="sync"`` and goes through the runner's sync path.
* ``nebula3_wrapped_async`` -- the same Thrift client bridged onto
  the asyncio loop via ``asyncio.to_thread`` inside every call.
  Declares ``api_style="async"`` and goes through the runner's
  async path. This is the documented exception to "sync stays
  sync, async stays async"; the wrapping is explicit in the slug
  so benchmark numbers are read in context.

The delta between the two adapters' numbers is the wrapping tax --
``to_thread`` dispatch overhead plus any cooperative-scheduling
effects on the calling loop."""

DEFAULT_CLIENT: str = "nebula3_wrapped_async"
"""Slug used by the benchmark command when ``--client`` is omitted.

The wrapped-async slug stays the default because the loader and
verify command both run on the async harness and need the wrapped
``afetch`` surface (plus its ``SHOW STATS`` cache). Benchmark callers
can target the native-sync sibling explicitly via ``--client nebula3_sync``.
"""
