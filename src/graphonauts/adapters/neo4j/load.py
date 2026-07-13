"""Neo4j native load via Cypher ``LOAD CSV`` against bind-mounted SF1 CSVs.

**Why ``LOAD CSV`` and not ``neo4j-admin database import``?** ``neo4j-admin
import`` is the documented best-practice native ETL for Neo4j. It takes vertex
CSVs containing only own properties plus separate edge CSVs with ``:START_ID``,
``:END_ID``, ``:TYPE`` header annotations. The published LDBC SNB Interactive
v1 CSV variants (``CsvMergeForeign`` / ``CsvCompositeMergeForeign``) embed FKs
inside vertex CSVs -- not a shape ``neo4j-admin import`` can consume directly.
Two paths to use ``neo4j-admin import`` exist: (a) preprocess the LDBC CSVs
into split vertex/edge files with header annotations, or (b) generate custom
CSVs from LDBC Datagen. Both are non-trivial preprocessing steps. This loader
picks ``LOAD CSV``; switching to ``neo4j-admin import`` is a candidate
follow-up if needed at higher SF.

The compose file bind-mounts ``data/raw`` to ``/var/lib/neo4j/import``. The
dataset directory inside the container is then::

    /var/lib/neo4j/import/sf1/social_network-sf1-<variant>/{static,dynamic}/

**Column-name handling.** The published archives ship pipe-delimited CSVs
with header rows. Vertex files use plain identifiers (``id``, ``firstName``,
``creationDate``, ``place``, ``creator``, ``moderator``) -- accessible via
``row.<name>`` in Cypher when ``LOAD CSV WITH HEADERS`` is used. The single
exception inside vertex files is ``post_0_0.csv`` which has a column literally
called ``Forum.id``; that one needs the string-subscript form
``row["Forum.id"]`` because Cypher interprets backticks-in-brackets as a
variable reference, not a quoted key.

Edge files (e.g. ``person_knows_person_0_0.csv``) use dotted column names
(``Person.id|Person.id|creationDate``) and one of them duplicates the same
header twice -- ``WITH HEADERS`` would collapse the two into a single map
key. To keep one consistent style across edge files we load them **without
headers** and skip the header row with ``WHERE row[0] <> '<known header>'``.

**Multi-valued person properties (Composite variant).** In the
``CsvCompositeMergeForeign`` variant the multi-valued ``email`` and
``language`` properties are merged into ``person_0_0.csv`` as
semicolon-separated lists; this loader uses ``split(row.email, ';')`` to
materialise them as Cypher lists on the Person node. (The dedicated
``person_email_emailaddress`` and ``person_speaks_language`` files only exist
in the ``CsvMergeForeign`` variant.)

**Index timing.** ``UNIQUE`` constraints on each vertex's ``id`` are created
**before** the data load -- ``MATCH (p:Person {id: row.id})`` during edge
ingest needs them or it's a full label scan per row. Secondary indices are
created after all data has landed. The constraint / secondary split is
documented in ``adapters/neo4j/_shared/schema.py`` and ``docs/loading/neo4j.md``.
"""

from dataclasses import dataclass

from graphonauts.adapters.neo4j import CSV_VARIANT, DATA_RAW_PATH
from graphonauts.adapters.neo4j._shared.schema import (
    CLEAR_STATEMENT,
    POST_LOAD_INDICES,
    PRE_LOAD_CONSTRAINTS,
)
from graphonauts.adapters.neo4j.neo4j_async.client import Neo4jClient
from graphonauts.utils import printer

CHUNK_ROWS = 5000


@dataclass(frozen=True)
class CsvImportSpec:
    """One LDBC CSV file -> Cypher ingest step."""

    csv_relpath: str
    label: str
    cypher: str


def _file_uri(csv_relpath: str) -> str:
    """Build the ``file:///`` URI Neo4j's ``LOAD CSV`` expects.

    Neo4j 5.x interprets the path portion of ``file:///<path>`` as **relative
    to** ``server.directories.import``, not as an absolute filesystem path.
    The leading ``/`` is stripped and the import directory is prepended,
    regardless of ``dbms.security.allow_csv_import_from_file_urls``. So an
    absolute-looking ``file:///var/lib/snb/raw/foo.csv`` is rejected because
    Neo4j tries to resolve it as ``<import_dir>/var/lib/snb/raw/foo.csv``,
    which obviously does not exist.
    """
    return f"file:///sf1/social_network-sf1-{CSV_VARIANT}/{csv_relpath}"


# ---------------------------------------------------------------------------
# Vertex steps. Use LOAD CSV WITH HEADERS; column names match the actual
# headers shipped in the archives. ``row["Forum.id"]`` is the one bracketed
# access we need (post_0_0.csv has a column literally called "Forum.id").
# ---------------------------------------------------------------------------

VERTEX_STEPS: list[CsvImportSpec] = [
    CsvImportSpec(
        "static/place_0_0.csv",
        "Place",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/place_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Place {{
                id: toInteger(row.id), name: row.name, url: row.url, type: row.type
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "static/tagclass_0_0.csv",
        "TagClass",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/tagclass_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:TagClass {{
                id: toInteger(row.id), name: row.name, url: row.url
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "static/tag_0_0.csv",
        "Tag",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/tag_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Tag {{
                id: toInteger(row.id), name: row.name, url: row.url
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "static/organisation_0_0.csv",
        "Organisation",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/organisation_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Organisation {{
                id: toInteger(row.id), type: row.type, name: row.name, url: row.url
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/person_0_0.csv",
        "Person (with merged language/email lists)",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/person_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Person {{
                id: toInteger(row.id),
                firstName: row.firstName, lastName: row.lastName,
                gender: row.gender,
                birthday: date(row.birthday),
                creationDate: datetime(row.creationDate),
                locationIP: row.locationIP, browserUsed: row.browserUsed,
                language: CASE WHEN row.language IS NULL OR row.language = '' THEN [] ELSE split(row.language, ';') END,
                email: CASE WHEN row.email IS NULL OR row.email = '' THEN [] ELSE split(row.email, ';') END
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_0_0.csv",
        "Forum",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/forum_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Forum {{
                id: toInteger(row.id),
                title: row.title,
                creationDate: datetime(row.creationDate)
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/post_0_0.csv",
        "Post",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/post_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Post {{
                id: toInteger(row.id),
                imageFile: row.imageFile,
                creationDate: datetime(row.creationDate),
                locationIP: row.locationIP, browserUsed: row.browserUsed,
                language: row.language,
                content: row.content,
                length: toInteger(row.length)
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "Comment",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/comment_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            CREATE (:Comment {{
                id: toInteger(row.id),
                creationDate: datetime(row.creationDate),
                locationIP: row.locationIP, browserUsed: row.browserUsed,
                content: row.content,
                length: toInteger(row.length)
            }})
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
]


# ---------------------------------------------------------------------------
# Edge steps. Mix of two patterns:
#  - merged FK columns inside vertex CSVs (Place.isPartOf, Tag.hasType, etc.)
#    -- read by re-LOAD CSV'ing the same vertex file with MATCH..MATCH..CREATE,
#    using WITH HEADERS so we can filter empty FK rows easily.
#  - dedicated edge CSVs (knows, likes, hasInterest, etc.) -- loaded WITHOUT
#    HEADERS using positional access, with the header row skipped via
#    ``WHERE row[0] <> '<known header>'``. This is necessary because
#    ``person_knows_person_0_0.csv`` has duplicate ``Person.id`` headers; using
#    positional access uniformly across all edge files keeps the code style
#    consistent.
# ---------------------------------------------------------------------------

EDGE_STEPS: list[CsvImportSpec] = [
    # --- Merged FKs from static vertex files ---
    CsvImportSpec(
        "static/place_0_0.csv",
        "PLACE_IS_PART_OF",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/place_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.isPartOf IS NOT NULL AND row.isPartOf <> ''
        CALL (row) {{
            MATCH (child:Place {{id: toInteger(row.id)}})
            MATCH (parent:Place {{id: toInteger(row.isPartOf)}})
            CREATE (child)-[:IS_PART_OF]->(parent)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "static/tagclass_0_0.csv",
        "IS_SUBCLASS_OF",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/tagclass_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.isSubclassOf IS NOT NULL AND row.isSubclassOf <> ''
        CALL (row) {{
            MATCH (child:TagClass {{id: toInteger(row.id)}})
            MATCH (parent:TagClass {{id: toInteger(row.isSubclassOf)}})
            CREATE (child)-[:IS_SUBCLASS_OF]->(parent)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "static/tag_0_0.csv",
        "HAS_TYPE",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/tag_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.hasType IS NOT NULL AND row.hasType <> ''
        CALL (row) {{
            MATCH (t:Tag {{id: toInteger(row.id)}})
            MATCH (tc:TagClass {{id: toInteger(row.hasType)}})
            CREATE (t)-[:HAS_TYPE]->(tc)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "static/organisation_0_0.csv",
        "ORGANISATION_IS_LOCATED_IN",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("static/organisation_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.place IS NOT NULL AND row.place <> ''
        CALL (row) {{
            MATCH (o:Organisation {{id: toInteger(row.id)}})
            MATCH (p:Place {{id: toInteger(row.place)}})
            CREATE (o)-[:IS_LOCATED_IN]->(p)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    # --- Merged FKs from dynamic vertex files ---
    CsvImportSpec(
        "dynamic/person_0_0.csv",
        "PERSON_IS_LOCATED_IN",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/person_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.place IS NOT NULL AND row.place <> ''
        CALL (row) {{
            MATCH (person:Person {{id: toInteger(row.id)}})
            MATCH (city:Place {{id: toInteger(row.place)}})
            CREATE (person)-[:IS_LOCATED_IN]->(city)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_0_0.csv",
        "HAS_MODERATOR",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/forum_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.moderator IS NOT NULL AND row.moderator <> ''
        CALL (row) {{
            MATCH (forum:Forum {{id: toInteger(row.id)}})
            MATCH (mod:Person {{id: toInteger(row.moderator)}})
            CREATE (forum)-[:HAS_MODERATOR]->(mod)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/post_0_0.csv",
        "POST_HAS_CREATOR/CONTAINER_OF/POST_IS_LOCATED_IN",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/post_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            MATCH (post:Post {{id: toInteger(row.id)}})
            MATCH (creator:Person {{id: toInteger(row.creator)}})
            MATCH (forum:Forum {{id: toInteger(row["Forum.id"])}})
            MATCH (place:Place {{id: toInteger(row.place)}})
            CREATE (post)-[:HAS_CREATOR]->(creator)
            CREATE (forum)-[:CONTAINER_OF]->(post)
            CREATE (post)-[:IS_LOCATED_IN]->(place)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "COMMENT_HAS_CREATOR/COMMENT_IS_LOCATED_IN",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/comment_0_0.csv")}' AS row FIELDTERMINATOR '|'
        CALL (row) {{
            MATCH (c:Comment {{id: toInteger(row.id)}})
            MATCH (creator:Person {{id: toInteger(row.creator)}})
            MATCH (place:Place {{id: toInteger(row.place)}})
            CREATE (c)-[:HAS_CREATOR]->(creator)
            CREATE (c)-[:IS_LOCATED_IN]->(place)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "REPLY_OF_POST",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/comment_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.replyOfPost IS NOT NULL AND row.replyOfPost <> ''
        CALL (row) {{
            MATCH (c:Comment {{id: toInteger(row.id)}})
            MATCH (parent:Post {{id: toInteger(row.replyOfPost)}})
            CREATE (c)-[:REPLY_OF]->(parent)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_0_0.csv",
        "REPLY_OF_COMMENT",
        f"""
        LOAD CSV WITH HEADERS FROM '{_file_uri("dynamic/comment_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row.replyOfComment IS NOT NULL AND row.replyOfComment <> ''
        CALL (row) {{
            MATCH (c:Comment {{id: toInteger(row.id)}})
            MATCH (parent:Comment {{id: toInteger(row.replyOfComment)}})
            CREATE (c)-[:REPLY_OF]->(parent)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    # --- Dedicated edge files: positional access + manual header skip ---
    CsvImportSpec(
        "dynamic/person_knows_person_0_0.csv",
        "KNOWS",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/person_knows_person_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Person.id'
        CALL (row) {{
            MATCH (a:Person {{id: toInteger(row[0])}})
            MATCH (b:Person {{id: toInteger(row[1])}})
            CREATE (a)-[:KNOWS {{creationDate: datetime(row[2])}}]->(b)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/person_likes_post_0_0.csv",
        "LIKES (post)",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/person_likes_post_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Person.id'
        CALL (row) {{
            MATCH (p:Person {{id: toInteger(row[0])}})
            MATCH (post:Post {{id: toInteger(row[1])}})
            CREATE (p)-[:LIKES {{creationDate: datetime(row[2])}}]->(post)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/person_likes_comment_0_0.csv",
        "LIKES (comment)",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/person_likes_comment_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Person.id'
        CALL (row) {{
            MATCH (p:Person {{id: toInteger(row[0])}})
            MATCH (c:Comment {{id: toInteger(row[1])}})
            CREATE (p)-[:LIKES {{creationDate: datetime(row[2])}}]->(c)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/person_hasInterest_tag_0_0.csv",
        "HAS_INTEREST",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/person_hasInterest_tag_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Person.id'
        CALL (row) {{
            MATCH (p:Person {{id: toInteger(row[0])}})
            MATCH (t:Tag {{id: toInteger(row[1])}})
            CREATE (p)-[:HAS_INTEREST]->(t)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/person_studyAt_organisation_0_0.csv",
        "STUDY_AT",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/person_studyAt_organisation_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Person.id'
        CALL (row) {{
            MATCH (p:Person {{id: toInteger(row[0])}})
            MATCH (o:Organisation {{id: toInteger(row[1])}})
            CREATE (p)-[:STUDY_AT {{classYear: toInteger(row[2])}}]->(o)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/person_workAt_organisation_0_0.csv",
        "WORK_AT",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/person_workAt_organisation_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Person.id'
        CALL (row) {{
            MATCH (p:Person {{id: toInteger(row[0])}})
            MATCH (o:Organisation {{id: toInteger(row[1])}})
            CREATE (p)-[:WORK_AT {{workFrom: toInteger(row[2])}}]->(o)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_hasMember_person_0_0.csv",
        "HAS_MEMBER",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/forum_hasMember_person_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Forum.id'
        CALL (row) {{
            MATCH (f:Forum {{id: toInteger(row[0])}})
            MATCH (p:Person {{id: toInteger(row[1])}})
            CREATE (f)-[:HAS_MEMBER {{joinDate: datetime(row[2])}}]->(p)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/forum_hasTag_tag_0_0.csv",
        "FORUM_HAS_TAG",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/forum_hasTag_tag_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Forum.id'
        CALL (row) {{
            MATCH (f:Forum {{id: toInteger(row[0])}})
            MATCH (t:Tag {{id: toInteger(row[1])}})
            CREATE (f)-[:HAS_TAG]->(t)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/post_hasTag_tag_0_0.csv",
        "POST_HAS_TAG",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/post_hasTag_tag_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Post.id'
        CALL (row) {{
            MATCH (p:Post {{id: toInteger(row[0])}})
            MATCH (t:Tag {{id: toInteger(row[1])}})
            CREATE (p)-[:HAS_TAG]->(t)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
    CsvImportSpec(
        "dynamic/comment_hasTag_tag_0_0.csv",
        "COMMENT_HAS_TAG",
        f"""
        LOAD CSV FROM '{_file_uri("dynamic/comment_hasTag_tag_0_0.csv")}' AS row FIELDTERMINATOR '|'
        WITH row WHERE row[0] <> 'Comment.id'
        CALL (row) {{
            MATCH (c:Comment {{id: toInteger(row[0])}})
            MATCH (t:Tag {{id: toInteger(row[1])}})
            CREATE (c)-[:HAS_TAG]->(t)
        }} IN TRANSACTIONS OF {CHUNK_ROWS} ROWS
        """,
    ),
]


class Neo4jLoader:
    """Loads LDBC SNB SF1 into Neo4j via Cypher LOAD CSV."""

    def __init__(self, client: Neo4jClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"

    async def aload(self) -> None:
        async with self:
            self._verify_dataset_present()

            printer.task_start("Clearing database")
            await self._aclear()
            printer.task_done("Clearing database")

            printer.task_start("Creating constraints")
            await self._acreate_constraints()
            printer.task_done("Creating constraints")

            for spec in VERTEX_STEPS:
                label = f"Loading {spec.label}"
                printer.task_start(label)
                await self._arun(spec.cypher)
                printer.task_done(label)

            for spec in EDGE_STEPS:
                label = f"Loading {spec.label}"
                printer.task_start(label)
                await self._arun(spec.cypher)
                printer.task_done(label)

            printer.task_start("Creating secondary indices")
            await self._acreate_indices()
            printer.task_done("Creating secondary indices")

    async def aclear(self) -> None:
        await self._aclear()

    async def __aenter__(self) -> "Neo4jLoader":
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
                f"The compose file bind-mounts data/raw into the Neo4j container's "
                f"server.directories.import location."
            )

    async def _aclear(self) -> None:
        async with self.client.asession() as session:
            await session.run(CLEAR_STATEMENT)

    async def _acreate_constraints(self) -> None:
        async with self.client.asession() as session:
            for ddl in PRE_LOAD_CONSTRAINTS:
                await session.run(ddl)

    async def _acreate_indices(self) -> None:
        async with self.client.asession() as session:
            for ddl in POST_LOAD_INDICES:
                await session.run(ddl)

    async def _arun(self, cypher: str) -> None:
        async with self.client.asession() as session:
            await session.run(cypher)
