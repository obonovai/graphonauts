"""Memgraph load: server-side ``LOAD CSV`` with ``USING PERIODIC COMMIT``.

Memgraph's ``LOAD CSV`` reads files directly from disk (the bind-mounted
``/var/lib/snb/raw``), so per-row data does not cross Bolt. Combined with
``USING PERIODIC COMMIT n`` the load chunks transactions every ``n`` rows
without buffering the whole file. This is the equivalent of Neo4j's
``LOAD CSV ... CALL { ... } IN TRANSACTIONS OF n ROWS`` pattern; an earlier
client-side ``UNWIND $rows`` implementation took ~3x longer because every
row was Bolt-serialized over the socket.

Memgraph's ``LOAD CSV`` syntax differs from Neo4j's in three small ways:

- ``WITH HEADER`` (singular), not ``WITH HEADERS``.
- ``DELIMITER "|"`` is a literal in the LOAD CSV clause itself, not a
  trailing ``FIELDTERMINATOR``.
- Variable scope flows naturally from ``LOAD CSV ... AS row`` into
  subsequent ``MATCH`` / ``CREATE`` clauses; no ``CALL (row) { ... }``
  scope-passing is needed.

For chunking we use the legacy ``USING PERIODIC COMMIT n`` pre-query
directive (Memgraph supports both this and ``CALL { ... } IN TRANSACTIONS``;
the directive is simpler to read and doesn't require ``WITH row`` inside
the subquery body).

**Two file-shape exceptions** carry over from the Neo4j adapter:

- ``post_0_0.csv`` has a column literally called ``Forum.id``. Memgraph's
  ``row.<name>`` accessor cannot parse the dot, so we use the standard
  string subscript ``row["Forum.id"]``.
- ``person_knows_person_0_0.csv`` ships duplicate ``Person.id`` headers,
  which ``WITH HEADER`` would silently collapse. That single file is loaded
  with ``NO HEADER``; we skip the header line via ``WHERE row[0] <>
  'Person.id'`` (positional) and access columns by index.

**Comment ``replyOf`` split** mirrors Neo4j: Cypher disallows ``MATCH``
inside ``FOREACH`` so we run ``REPLY_OF_POST`` and ``REPLY_OF_COMMENT`` as
separate passes with ``WHERE`` filters.

**Temporal typing** mirrors Neo4j (and Postgres): the StringDateFormatter CSVs
carry ``creationDate`` / ``joinDate`` / ``birthday`` as ISO-8601 strings, and
``_dt`` / ``_date`` parse them straight into native ``DateTime`` / ``Date``
values via ``datetime(...)`` / ``date(...)`` rather than storing raw integers or
strings. Memgraph 3.11 parses the archive's ``+0000`` offset directly into a
UTC-anchored value (and the container runs ``TZ=UTC``), so no epoch construction
or offset rewriting is needed. This is what lets the cross-engine equivalence
check line Memgraph up against the Postgres / Neo4j reference without any
per-query date arithmetic. ``classYear`` / ``workFrom`` stay integers, as in
Neo4j: they are calendar *years*, not instants.

**Empty text fields** are normalised to ``NULL`` to match the reference. Neo4j's
``LOAD CSV`` yields ``null`` for an absent field, whereas Memgraph's yields an
empty string ``""``; the LDBC image-only posts carry an empty ``content``, so
storing them as ``""`` would read as a mismatch against Neo4j's ``null`` in the
cross-engine equivalence check. ``Post.content`` / ``Comment.content`` are
therefore coalesced ``'' -> NULL`` at load, the same shape the Person spec
already applies to ``language`` / ``email``.

**Index timing** also mirrors Neo4j: ``CREATE INDEX ON
:Label(id)`` runs before the data load (so edge-ingest ``MATCH`` lookups
are O(1) probes instead of O(N) label scans), secondary indices after.
``FREE MEMORY`` between specs reclaims accumulated buffers in the in-memory
storage engine; final ``CREATE SNAPSHOT`` persists the loaded graph across
container restarts.
"""

from dataclasses import dataclass

from graphonauts.adapters.memgraph import CONTAINER_IMPORT_PATH, CSV_VARIANT, DATA_RAW_PATH
from graphonauts.adapters.memgraph._shared.schema import (
    CLEAR_STATEMENT,
    POST_LOAD_INDICES,
    PRE_LOAD_INDICES,
)
from graphonauts.adapters.memgraph.neo4j_async.client import MemgraphClient
from graphonauts.utils import printer

CHUNK_ROWS = 5_000


@dataclass(frozen=True)
class CsvImportSpec:
    """One LDBC CSV file -> Cypher ingest step."""

    csv_relpath: str
    label: str
    cypher: str


def _file_path(csv_relpath: str) -> str:
    """Build the absolute container-side path Memgraph's LOAD CSV expects."""
    return f"{CONTAINER_IMPORT_PATH}/sf1/social_network-sf1-{CSV_VARIANT}/{csv_relpath}"


def _dt(expr: str) -> str:
    """Cypher fragment parsing an ISO-8601 datetime string into a native datetime.

    The StringDateFormatter CSVs ship ``creationDate`` / ``joinDate`` as ISO-8601
    strings with an explicit ``+0000`` UTC offset. Memgraph's ``datetime()``
    parses that form directly into a UTC-anchored value (verified against Memgraph
    3.11), so -- like Neo4j and Postgres -- the loader stores a native temporal
    with no epoch construction and no offset rewriting. ``expr`` is the Cypher
    expression yielding the string, e.g. ``row.creationDate``.
    """
    return f"datetime({expr})"


def _date(expr: str) -> str:
    """Cypher fragment parsing an ISO-8601 date string into a native date.

    ``birthday`` arrives as a plain calendar date (``1989-12-03``); Memgraph's
    ``date()`` parses it directly. ``expr`` is the Cypher expression yielding the
    string, e.g. ``row.birthday``.
    """
    return f"date({expr})"


# ---------------------------------------------------------------------------
# Vertex steps. ``USING PERIODIC COMMIT n LOAD CSV ... WITH HEADER``.
# ---------------------------------------------------------------------------

VERTEX_STEPS: list[CsvImportSpec] = [
    CsvImportSpec(
        "static/place_0_0.csv",
        "Place",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/place_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Place {{
            id: toInteger(row.id), name: row.name, url: row.url, type: row.type
        }})
        """,
    ),
    CsvImportSpec(
        "static/tagclass_0_0.csv",
        "TagClass",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/tagclass_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:TagClass {{
            id: toInteger(row.id), name: row.name, url: row.url
        }})
        """,
    ),
    CsvImportSpec(
        "static/tag_0_0.csv",
        "Tag",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/tag_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Tag {{
            id: toInteger(row.id), name: row.name, url: row.url
        }})
        """,
    ),
    CsvImportSpec(
        "static/organisation_0_0.csv",
        "Organisation",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/organisation_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Organisation {{
            id: toInteger(row.id), type: row.type, name: row.name, url: row.url
        }})
        """,
    ),
    CsvImportSpec(
        "dynamic/person_0_0.csv",
        "Person (with merged language/email lists)",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Person {{
            id: toInteger(row.id),
            firstName: row.firstName, lastName: row.lastName,
            gender: row.gender,
            birthday: {_date("row.birthday")},
            creationDate: {_dt("row.creationDate")},
            locationIP: row.locationIP, browserUsed: row.browserUsed,
            language: CASE WHEN row.language IS NULL OR row.language = '' THEN [] ELSE split(row.language, ';') END,
            email: CASE WHEN row.email IS NULL OR row.email = '' THEN [] ELSE split(row.email, ';') END
        }})
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_0_0.csv",
        "Forum",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/forum_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Forum {{
            id: toInteger(row.id),
            title: row.title,
            creationDate: {_dt("row.creationDate")}
        }})
        """,
    ),
    CsvImportSpec(
        "dynamic/post_0_0.csv",
        "Post",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/post_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Post {{
            id: toInteger(row.id),
            imageFile: row.imageFile,
            creationDate: {_dt("row.creationDate")},
            locationIP: row.locationIP, browserUsed: row.browserUsed,
            language: row.language,
            content: CASE WHEN row.content IS NULL OR row.content = '' THEN NULL ELSE row.content END,
            length: toInteger(row.length)
        }})
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "Comment",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/comment_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        CREATE (:Comment {{
            id: toInteger(row.id),
            creationDate: {_dt("row.creationDate")},
            locationIP: row.locationIP, browserUsed: row.browserUsed,
            content: CASE WHEN row.content IS NULL OR row.content = '' THEN NULL ELSE row.content END,
            length: toInteger(row.length)
        }})
        """,
    ),
]


# ---------------------------------------------------------------------------
# Edge steps. Mix of merged-FK passes (re-LOAD vertex CSV with WHERE filter)
# and dedicated edge files (separate file per edge type).
# ---------------------------------------------------------------------------

EDGE_STEPS: list[CsvImportSpec] = [
    # --- Merged FKs from static vertex files ---
    CsvImportSpec(
        "static/place_0_0.csv",
        "PLACE_IS_PART_OF",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/place_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.isPartOf IS NOT NULL AND row.isPartOf <> ''
        MATCH (child:Place {{id: toInteger(row.id)}})
        MATCH (parent:Place {{id: toInteger(row.isPartOf)}})
        CREATE (child)-[:IS_PART_OF]->(parent)
        """,
    ),
    CsvImportSpec(
        "static/tagclass_0_0.csv",
        "IS_SUBCLASS_OF",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/tagclass_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.isSubclassOf IS NOT NULL AND row.isSubclassOf <> ''
        MATCH (child:TagClass {{id: toInteger(row.id)}})
        MATCH (parent:TagClass {{id: toInteger(row.isSubclassOf)}})
        CREATE (child)-[:IS_SUBCLASS_OF]->(parent)
        """,
    ),
    CsvImportSpec(
        "static/tag_0_0.csv",
        "HAS_TYPE",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/tag_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.hasType IS NOT NULL AND row.hasType <> ''
        MATCH (t:Tag {{id: toInteger(row.id)}})
        MATCH (tc:TagClass {{id: toInteger(row.hasType)}})
        CREATE (t)-[:HAS_TYPE]->(tc)
        """,
    ),
    CsvImportSpec(
        "static/organisation_0_0.csv",
        "ORGANISATION_IS_LOCATED_IN",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("static/organisation_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.place IS NOT NULL AND row.place <> ''
        MATCH (o:Organisation {{id: toInteger(row.id)}})
        MATCH (p:Place {{id: toInteger(row.place)}})
        CREATE (o)-[:IS_LOCATED_IN]->(p)
        """,
    ),
    # --- Merged FKs from dynamic vertex files ---
    CsvImportSpec(
        "dynamic/person_0_0.csv",
        "PERSON_IS_LOCATED_IN",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.place IS NOT NULL AND row.place <> ''
        MATCH (person:Person {{id: toInteger(row.id)}})
        MATCH (city:Place {{id: toInteger(row.place)}})
        CREATE (person)-[:IS_LOCATED_IN]->(city)
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_0_0.csv",
        "HAS_MODERATOR",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/forum_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.moderator IS NOT NULL AND row.moderator <> ''
        MATCH (forum:Forum {{id: toInteger(row.id)}})
        MATCH (mod:Person {{id: toInteger(row.moderator)}})
        CREATE (forum)-[:HAS_MODERATOR]->(mod)
        """,
    ),
    CsvImportSpec(
        "dynamic/post_0_0.csv",
        "POST_HAS_CREATOR/CONTAINER_OF/POST_IS_LOCATED_IN",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/post_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        MATCH (post:Post {{id: toInteger(row.id)}})
        MATCH (creator:Person {{id: toInteger(row.creator)}})
        MATCH (forum:Forum {{id: toInteger(row["Forum.id"])}})
        MATCH (place:Place {{id: toInteger(row.place)}})
        CREATE (post)-[:HAS_CREATOR]->(creator)
        CREATE (forum)-[:CONTAINER_OF]->(post)
        CREATE (post)-[:IS_LOCATED_IN]->(place)
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "COMMENT_HAS_CREATOR/COMMENT_IS_LOCATED_IN",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/comment_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        MATCH (c:Comment {{id: toInteger(row.id)}})
        MATCH (creator:Person {{id: toInteger(row.creator)}})
        MATCH (place:Place {{id: toInteger(row.place)}})
        CREATE (c)-[:HAS_CREATOR]->(creator)
        CREATE (c)-[:IS_LOCATED_IN]->(place)
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "REPLY_OF_POST",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/comment_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.replyOfPost IS NOT NULL AND row.replyOfPost <> ''
        MATCH (c:Comment {{id: toInteger(row.id)}})
        MATCH (parent:Post {{id: toInteger(row.replyOfPost)}})
        CREATE (c)-[:REPLY_OF]->(parent)
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "REPLY_OF_COMMENT",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/comment_0_0.csv")}' WITH HEADER DELIMITER "|" AS row
        WITH row WHERE row.replyOfComment IS NOT NULL AND row.replyOfComment <> ''
        MATCH (c:Comment {{id: toInteger(row.id)}})
        MATCH (parent:Comment {{id: toInteger(row.replyOfComment)}})
        CREATE (c)-[:REPLY_OF]->(parent)
        """,
    ),
    # --- Dedicated edge files. Use ``NO HEADER`` with positional access for
    # ``person_knows_person_0_0.csv`` (duplicate ``Person.id`` headers); the
    # other edge files have headers like ``Forum.id|Person.id`` which would
    # parse fine WITH HEADER + bracket access, but keeping them on the same
    # positional pattern is consistent and dodges the dot-in-key dance.
    CsvImportSpec(
        "dynamic/person_knows_person_0_0.csv",
        "KNOWS",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_knows_person_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Person.id'
        MATCH (a:Person {{id: toInteger(row[0])}})
        MATCH (b:Person {{id: toInteger(row[1])}})
        CREATE (a)-[:KNOWS {{creationDate: {_dt("row[2]")}}}]->(b)
        """,
    ),
    CsvImportSpec(
        "dynamic/person_likes_post_0_0.csv",
        "LIKES (post)",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_likes_post_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Person.id'
        MATCH (p:Person {{id: toInteger(row[0])}})
        MATCH (post:Post {{id: toInteger(row[1])}})
        CREATE (p)-[:LIKES {{creationDate: {_dt("row[2]")}}}]->(post)
        """,
    ),
    CsvImportSpec(
        "dynamic/person_likes_comment_0_0.csv",
        "LIKES (comment)",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_likes_comment_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Person.id'
        MATCH (p:Person {{id: toInteger(row[0])}})
        MATCH (c:Comment {{id: toInteger(row[1])}})
        CREATE (p)-[:LIKES {{creationDate: {_dt("row[2]")}}}]->(c)
        """,
    ),
    CsvImportSpec(
        "dynamic/person_hasInterest_tag_0_0.csv",
        "HAS_INTEREST",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_hasInterest_tag_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Person.id'
        MATCH (p:Person {{id: toInteger(row[0])}})
        MATCH (t:Tag {{id: toInteger(row[1])}})
        CREATE (p)-[:HAS_INTEREST]->(t)
        """,
    ),
    CsvImportSpec(
        "dynamic/person_studyAt_organisation_0_0.csv",
        "STUDY_AT",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_studyAt_organisation_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Person.id'
        MATCH (p:Person {{id: toInteger(row[0])}})
        MATCH (o:Organisation {{id: toInteger(row[1])}})
        CREATE (p)-[:STUDY_AT {{classYear: toInteger(row[2])}}]->(o)
        """,
    ),
    CsvImportSpec(
        "dynamic/person_workAt_organisation_0_0.csv",
        "WORK_AT",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/person_workAt_organisation_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Person.id'
        MATCH (p:Person {{id: toInteger(row[0])}})
        MATCH (o:Organisation {{id: toInteger(row[1])}})
        CREATE (p)-[:WORK_AT {{workFrom: toInteger(row[2])}}]->(o)
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_hasMember_person_0_0.csv",
        "HAS_MEMBER",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/forum_hasMember_person_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Forum.id'
        MATCH (f:Forum {{id: toInteger(row[0])}})
        MATCH (p:Person {{id: toInteger(row[1])}})
        CREATE (f)-[:HAS_MEMBER {{joinDate: {_dt("row[2]")}}}]->(p)
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_hasTag_tag_0_0.csv",
        "FORUM_HAS_TAG",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/forum_hasTag_tag_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Forum.id'
        MATCH (f:Forum {{id: toInteger(row[0])}})
        MATCH (t:Tag {{id: toInteger(row[1])}})
        CREATE (f)-[:HAS_TAG]->(t)
        """,
    ),
    CsvImportSpec(
        "dynamic/post_hasTag_tag_0_0.csv",
        "POST_HAS_TAG",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/post_hasTag_tag_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Post.id'
        MATCH (p:Post {{id: toInteger(row[0])}})
        MATCH (t:Tag {{id: toInteger(row[1])}})
        CREATE (p)-[:HAS_TAG]->(t)
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_hasTag_tag_0_0.csv",
        "COMMENT_HAS_TAG",
        f"""
        USING PERIODIC COMMIT {CHUNK_ROWS}
        LOAD CSV FROM '{_file_path("dynamic/comment_hasTag_tag_0_0.csv")}' NO HEADER DELIMITER "|" AS row
        WITH row WHERE row[0] <> 'Comment.id'
        MATCH (c:Comment {{id: toInteger(row[0])}})
        MATCH (t:Tag {{id: toInteger(row[1])}})
        CREATE (c)-[:HAS_TAG]->(t)
        """,
    ),
]


class MemgraphLoader:
    """Loads LDBC SNB SF1 into Memgraph via server-side LOAD CSV."""

    def __init__(self, client: MemgraphClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"

    async def aload(self) -> None:
        async with self:
            self._verify_dataset_present()

            printer.task_start("Clearing database")
            await self._aclear()
            printer.task_done("Clearing database")

            printer.task_start("Creating pre-load indices")
            await self._acreate_pre_load_indices()
            printer.task_done("Creating pre-load indices")

            for spec in VERTEX_STEPS:
                label = f"Loading {spec.label}"
                printer.task_start(label)
                await self._arun(spec.cypher)
                await self._afree_memory()
                printer.task_done(label)

            for spec in EDGE_STEPS:
                label = f"Loading {spec.label}"
                printer.task_start(label)
                await self._arun(spec.cypher)
                await self._afree_memory()
                printer.task_done(label)

            printer.task_start("Creating secondary indices")
            await self._acreate_indices()
            printer.task_done("Creating secondary indices")

            printer.task_start("Creating snapshot")
            await self._acreate_snapshot()
            printer.task_done("Creating snapshot")

    async def aclear(self) -> None:
        await self._aclear()

    async def __aenter__(self) -> "MemgraphLoader":
        self.client.connect()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback) -> None:  # type: ignore[no-untyped-def]
        await self.client.aclose()

    def _verify_dataset_present(self) -> None:
        if not self.dataset_root.exists():
            raise FileNotFoundError(
                f"Dataset directory not found on host: {self.dataset_root}\n"
                f"Download a SF1 archive from https://ldbcouncil.org/benchmarks/snb/datasets/ "
                f"with variant '{CSV_VARIANT}' and extract under data/raw/sf1/. "
                f"The compose file bind-mounts data/raw to {CONTAINER_IMPORT_PATH}."
            )

    async def _aclear(self) -> None:
        async with self.client.asession() as session:
            await session.run(CLEAR_STATEMENT)

    async def _acreate_pre_load_indices(self) -> None:
        async with self.client.asession() as session:
            for ddl in PRE_LOAD_INDICES:
                await session.run(ddl)

    async def _acreate_indices(self) -> None:
        async with self.client.asession() as session:
            for ddl in POST_LOAD_INDICES:
                await session.run(ddl)

    async def _afree_memory(self) -> None:
        async with self.client.asession() as session:
            await session.run("FREE MEMORY")

    async def _acreate_snapshot(self) -> None:
        async with self.client.asession() as session:
            await session.run("CREATE SNAPSHOT")

    async def _arun(self, cypher: str) -> None:
        async with self.client.asession() as session:
            await session.run(cypher)
