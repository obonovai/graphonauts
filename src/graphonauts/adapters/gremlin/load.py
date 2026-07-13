"""TinkerGraph native load via server-side Gremlin-Groovy scripts.

**Why server-side scripts and not client-side traversals?** gremlinpython has
no bulk-import tool; shipping ~20M ``addV``/``addE`` calls (or even chunked
batches) over the WebSocket takes hours. Instead, each step submits one
self-contained Groovy script that the server JVM executes against the
bind-mounted CSVs -- the same "let the engine read the file" shape as Neo4j's
``LOAD CSV`` -- so the whole SF1 load lands in minutes. The compose file
mounts ``data/raw`` at ``/var/lib/snb/raw`` inside the container.

**Edge wiring.** Sessionless Gremlin Server requests share no bindings, so
edge scripts cannot reuse lookup state from earlier requests. Every edge
script rebuilds the id->vertex HashMaps it needs with one full
``graph.vertices()`` sweep (seconds), then resolves both endpoints with O(1)
map gets per CSV row.

**Idempotency.** ``aload()`` always starts from ``graph.clear()``; re-running
the command rebuilds the graph from scratch. TinkerGraph is in-memory, so a
container restart also empties the graph -- re-run ``graphonauts load gremlin``
afterwards.

**Per-step counts.** Every script returns the number of elements it created,
keyed by the canonical ``EXPECTED_COUNTS_SF1`` entity names. The loader prints
them and soft-warns on mismatch; these per-step counts are the load gate --
there is no ``verify`` for gremlin (the count sweep OOM-kills the in-memory
graph, so ``graphonauts verify gremlin`` is intentionally unsupported).
"""

import time
from dataclasses import dataclass
from textwrap import indent

from graphonauts.adapters.gremlin import CSV_VARIANT, DATA_RAW_PATH
from graphonauts.adapters.gremlin._shared.schema import (
    CLEAR_SCRIPT,
    DATASET_CONTAINER_ROOT,
    GROOVY_DATE_PREAMBLE,
    MOUNT_PROBE_SCRIPT,
    vertex_map_prepass,
)
from graphonauts.adapters.gremlin.gremlin_python_wrapped_async.client import GremlinClient
from graphonauts.base.ldbc_snb import EXPECTED_COUNTS_SF1
from graphonauts.utils import printer

# Per-request evaluationTimeout for load scripts (also the server-side default
# in docker/gremlin/conf/gremlin-server.yaml). The biggest single step
# (comment_0_0.csv, ~2M rows -> ~5.1M edges) finishes well inside this.
LOAD_TIMEOUT_MS = 1_800_000


@dataclass(frozen=True)
class GroovyStep:
    """One LDBC CSV file -> server-side Groovy ingest step."""

    csv_relpath: str
    label: str
    script: str


def _foreach_rows(csv_relpath: str, body: str) -> str:
    """Groovy loop over the data rows of one CSV (header skipped).

    ``split('\\|', -1)``: the pipe is a regex metacharacter, and the ``-1``
    limit keeps trailing empty fields (comment rows end with an empty
    ``replyOfComment`` column that ``split`` would otherwise drop).
    """
    return (
        f"new File('{DATASET_CONTAINER_ROOT}/{csv_relpath}').eachLine('UTF-8') {{ line, no ->\n"
        "    if (no == 1) return\n"
        "    def f = line.split('\\\\|', -1)\n"
        f"{indent(body.strip(), '    ')}\n"
        "}"
    )


def _vertex_step(csv_relpath: str, entity: str, body: str, *, dates: bool = False) -> GroovyStep:
    parts = [GROOVY_DATE_PREAMBLE] if dates else []
    parts += ["long n = 0", _foreach_rows(csv_relpath, body.strip() + "\nn++"), f"[['{entity}': n]]"]
    return GroovyStep(csv_relpath, entity, "\n".join(parts))


def _edge_step(
    csv_relpath: str,
    entity: str,
    prepass: tuple[str, ...],
    edge_stmt: str,
    *,
    guard: int | None = None,
    dates: bool = False,
) -> GroovyStep:
    """Single-edge-kind step. ``guard`` skips rows whose FK column is empty."""
    body = f"if (f[{guard}]) {{ {edge_stmt}; n++ }}" if guard is not None else f"{edge_stmt}\nn++"
    parts = [GROOVY_DATE_PREAMBLE] if dates else []
    parts += [vertex_map_prepass(*prepass), "long n = 0", _foreach_rows(csv_relpath, body), f"[['{entity}': n]]"]
    return GroovyStep(csv_relpath, entity, "\n".join(parts))


# ---------------------------------------------------------------------------
# Vertex steps. Column indices follow the CsvCompositeMergeForeign headers
# (documented per step). Optional text columns are guarded so a NULL in
# Postgres is an *absent* property here -- same convention as the Neo4j load,
# and what makes `.hasNot('col')` the correct IS NULL translation.
# ---------------------------------------------------------------------------

VERTEX_STEPS: list[GroovyStep] = [
    # id|name|url|type|isPartOf
    _vertex_step(
        "static/place_0_0.csv",
        "Place",
        "graph.addVertex(T.label, 'Place', 'id', f[0] as Long, 'name', f[1], 'url', f[2], 'type', f[3])",
    ),
    # id|name|url|isSubclassOf
    _vertex_step(
        "static/tagclass_0_0.csv",
        "TagClass",
        "graph.addVertex(T.label, 'TagClass', 'id', f[0] as Long, 'name', f[1], 'url', f[2])",
    ),
    # id|name|url|hasType
    _vertex_step(
        "static/tag_0_0.csv",
        "Tag",
        "graph.addVertex(T.label, 'Tag', 'id', f[0] as Long, 'name', f[1], 'url', f[2])",
    ),
    # id|type|name|url|place
    _vertex_step(
        "static/organisation_0_0.csv",
        "Organisation",
        "graph.addVertex(T.label, 'Organisation', 'id', f[0] as Long, 'type', f[1], 'name', f[2], 'url', f[3])",
    ),
    # id|firstName|lastName|gender|birthday|creationDate|locationIP|browserUsed|place|language|email
    _vertex_step(
        "dynamic/person_0_0.csv",
        "Person",
        """
def v = graph.addVertex(T.label, 'Person', 'id', f[0] as Long,
    'firstName', f[1], 'lastName', f[2], 'gender', f[3],
    'birthday', isoD(f[4]), 'creationDate', iso(f[5]),
    'locationIP', f[6], 'browserUsed', f[7])
if (f[9]) f[9].split(';').each { v.property(VertexProperty.Cardinality.list, 'language', it) }
if (f[10]) f[10].split(';').each { v.property(VertexProperty.Cardinality.list, 'email', it) }
""",
        dates=True,
    ),
    # id|title|creationDate|moderator
    _vertex_step(
        "dynamic/forum_0_0.csv",
        "Forum",
        "graph.addVertex(T.label, 'Forum', 'id', f[0] as Long, 'title', f[1], 'creationDate', iso(f[2]))",
        dates=True,
    ),
    # id|imageFile|creationDate|locationIP|browserUsed|language|content|length|creator|Forum.id|place
    _vertex_step(
        "dynamic/post_0_0.csv",
        "Post",
        """
def v = graph.addVertex(T.label, 'Post', 'id', f[0] as Long,
    'creationDate', iso(f[2]), 'locationIP', f[3], 'browserUsed', f[4],
    'length', f[7] as Integer)
if (f[1]) v.property('imageFile', f[1])
if (f[5]) v.property('language', f[5])
if (f[6]) v.property('content', f[6])
""",
        dates=True,
    ),
    # id|creationDate|locationIP|browserUsed|content|length|creator|place|replyOfPost|replyOfComment
    _vertex_step(
        "dynamic/comment_0_0.csv",
        "Comment",
        """
def v = graph.addVertex(T.label, 'Comment', 'id', f[0] as Long,
    'creationDate', iso(f[1]), 'locationIP', f[2], 'browserUsed', f[3],
    'length', f[5] as Integer)
if (f[4]) v.property('content', f[4])
""",
        dates=True,
    ),
]


# ---------------------------------------------------------------------------
# Edge steps. Two shapes, mirroring the Neo4j loader:
#  - merged FK columns inside vertex CSVs (place.isPartOf, post.creator, ...)
#    -- the same vertex file is re-read and each FK column becomes an edge;
#  - dedicated edge CSVs (knows, likes, hasInterest, ...).
# Edge labels are the unified SCREAMING_SNAKE set matching the Neo4j adapter's
# relationship types. Post and Comment bundle all their FK edges into
# one file pass each.
# ---------------------------------------------------------------------------

_POST_FK_SCRIPT = "\n".join(
    [
        vertex_map_prepass("Post", "Person", "Forum", "Place"),
        "long creator = 0",
        "long container = 0",
        "long located = 0",
        _foreach_rows(
            "dynamic/post_0_0.csv",
            """
def post = postById[f[0] as Long]
post.addEdge('HAS_CREATOR', personById[f[8] as Long]); creator++
forumById[f[9] as Long].addEdge('CONTAINER_OF', post); container++
post.addEdge('IS_LOCATED_IN', placeById[f[10] as Long]); located++
""",
        ),
        "[['POST_HAS_CREATOR': creator, 'CONTAINER_OF': container, 'POST_IS_LOCATED_IN': located]]",
    ]
)

_COMMENT_FK_SCRIPT = "\n".join(
    [
        vertex_map_prepass("Comment", "Person", "Place", "Post"),
        "long creator = 0",
        "long located = 0",
        "long replyPost = 0",
        "long replyComment = 0",
        _foreach_rows(
            "dynamic/comment_0_0.csv",
            """
def c = commentById[f[0] as Long]
c.addEdge('HAS_CREATOR', personById[f[6] as Long]); creator++
c.addEdge('IS_LOCATED_IN', placeById[f[7] as Long]); located++
if (f[8]) { c.addEdge('REPLY_OF', postById[f[8] as Long]); replyPost++ }
if (f[9]) { c.addEdge('REPLY_OF', commentById[f[9] as Long]); replyComment++ }
""",
        ),
        "[['COMMENT_HAS_CREATOR': creator, 'COMMENT_IS_LOCATED_IN': located,"
        " 'REPLY_OF_POST': replyPost, 'REPLY_OF_COMMENT': replyComment]]",
    ]
)

EDGE_STEPS: list[GroovyStep] = [
    # --- Merged FKs from static vertex files ---
    # place: id|name|url|type|isPartOf
    _edge_step(
        "static/place_0_0.csv",
        "PLACE_IS_PART_OF",
        ("Place",),
        "placeById[f[0] as Long].addEdge('IS_PART_OF', placeById[f[4] as Long])",
        guard=4,
    ),
    # tagclass: id|name|url|isSubclassOf
    _edge_step(
        "static/tagclass_0_0.csv",
        "IS_SUBCLASS_OF",
        ("TagClass",),
        "tagclassById[f[0] as Long].addEdge('IS_SUBCLASS_OF', tagclassById[f[3] as Long])",
        guard=3,
    ),
    # tag: id|name|url|hasType
    _edge_step(
        "static/tag_0_0.csv",
        "HAS_TYPE",
        ("Tag", "TagClass"),
        "tagById[f[0] as Long].addEdge('HAS_TYPE', tagclassById[f[3] as Long])",
        guard=3,
    ),
    # organisation: id|type|name|url|place
    _edge_step(
        "static/organisation_0_0.csv",
        "ORGANISATION_IS_LOCATED_IN",
        ("Organisation", "Place"),
        "organisationById[f[0] as Long].addEdge('IS_LOCATED_IN', placeById[f[4] as Long])",
        guard=4,
    ),
    # --- Merged FKs from dynamic vertex files ---
    # person: ...|place at f[8]
    _edge_step(
        "dynamic/person_0_0.csv",
        "PERSON_IS_LOCATED_IN",
        ("Person", "Place"),
        "personById[f[0] as Long].addEdge('IS_LOCATED_IN', placeById[f[8] as Long])",
        guard=8,
    ),
    # forum: id|title|creationDate|moderator
    _edge_step(
        "dynamic/forum_0_0.csv",
        "HAS_MODERATOR",
        ("Forum", "Person"),
        "forumById[f[0] as Long].addEdge('HAS_MODERATOR', personById[f[3] as Long])",
        guard=3,
    ),
    GroovyStep("dynamic/post_0_0.csv", "POST_HAS_CREATOR/CONTAINER_OF/POST_IS_LOCATED_IN", _POST_FK_SCRIPT),
    GroovyStep(
        "dynamic/comment_0_0.csv",
        "COMMENT_HAS_CREATOR/COMMENT_IS_LOCATED_IN/REPLY_OF",
        _COMMENT_FK_SCRIPT,
    ),
    # --- Dedicated edge files ---
    # Person.id|Person.id|creationDate
    _edge_step(
        "dynamic/person_knows_person_0_0.csv",
        "KNOWS",
        ("Person",),
        "personById[f[0] as Long].addEdge('KNOWS', personById[f[1] as Long], 'creationDate', iso(f[2]))",
        dates=True,
    ),
    # Person.id|Post.id|creationDate
    _edge_step(
        "dynamic/person_likes_post_0_0.csv",
        "LIKES_POST",
        ("Person", "Post"),
        "personById[f[0] as Long].addEdge('LIKES', postById[f[1] as Long], 'creationDate', iso(f[2]))",
        dates=True,
    ),
    # Person.id|Comment.id|creationDate
    _edge_step(
        "dynamic/person_likes_comment_0_0.csv",
        "LIKES_COMMENT",
        ("Person", "Comment"),
        "personById[f[0] as Long].addEdge('LIKES', commentById[f[1] as Long], 'creationDate', iso(f[2]))",
        dates=True,
    ),
    # Person.id|Tag.id
    _edge_step(
        "dynamic/person_hasInterest_tag_0_0.csv",
        "HAS_INTEREST",
        ("Person", "Tag"),
        "personById[f[0] as Long].addEdge('HAS_INTEREST', tagById[f[1] as Long])",
    ),
    # Person.id|Organisation.id|classYear
    _edge_step(
        "dynamic/person_studyAt_organisation_0_0.csv",
        "STUDY_AT",
        ("Person", "Organisation"),
        "personById[f[0] as Long].addEdge('STUDY_AT', organisationById[f[1] as Long], 'classYear', f[2] as Integer)",
    ),
    # Person.id|Organisation.id|workFrom
    _edge_step(
        "dynamic/person_workAt_organisation_0_0.csv",
        "WORK_AT",
        ("Person", "Organisation"),
        "personById[f[0] as Long].addEdge('WORK_AT', organisationById[f[1] as Long], 'workFrom', f[2] as Integer)",
    ),
    # Forum.id|Person.id|joinDate
    _edge_step(
        "dynamic/forum_hasMember_person_0_0.csv",
        "HAS_MEMBER",
        ("Forum", "Person"),
        "forumById[f[0] as Long].addEdge('HAS_MEMBER', personById[f[1] as Long], 'joinDate', iso(f[2]))",
        dates=True,
    ),
    # Forum.id|Tag.id
    _edge_step(
        "dynamic/forum_hasTag_tag_0_0.csv",
        "FORUM_HAS_TAG",
        ("Forum", "Tag"),
        "forumById[f[0] as Long].addEdge('HAS_TAG', tagById[f[1] as Long])",
    ),
    # Post.id|Tag.id
    _edge_step(
        "dynamic/post_hasTag_tag_0_0.csv",
        "POST_HAS_TAG",
        ("Post", "Tag"),
        "postById[f[0] as Long].addEdge('HAS_TAG', tagById[f[1] as Long])",
    ),
    # Comment.id|Tag.id
    _edge_step(
        "dynamic/comment_hasTag_tag_0_0.csv",
        "COMMENT_HAS_TAG",
        ("Comment", "Tag"),
        "commentById[f[0] as Long].addEdge('HAS_TAG', tagById[f[1] as Long])",
    ),
]


class GremlinLoader:
    """Loads LDBC SNB SF1 into TinkerGraph via server-side Groovy scripts."""

    def __init__(self, client: GremlinClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"
        self._per_entity_seconds: dict[str, float] = {}

    async def aload(self) -> None:
        async with self:
            self._verify_dataset_present()
            await self._aprobe_mount()

            printer.task_start("Clearing graph")
            await self.client.asubmit(CLEAR_SCRIPT, timeout_ms=LOAD_TIMEOUT_MS)
            printer.task_done("Clearing graph")

            for spec in [*VERTEX_STEPS, *EDGE_STEPS]:
                label = f"Loading {spec.label}"
                printer.task_start(label)
                started = time.perf_counter()
                rows = await self.client.asubmit(spec.script, timeout_ms=LOAD_TIMEOUT_MS)
                self._per_entity_seconds[spec.label] = round(time.perf_counter() - started, 6)
                counts = rows[0] if rows and isinstance(rows[0], dict) else {}
                printer.task_done(label, detail=", ".join(f"{k}={v:,}" for k, v in counts.items()))
                self._warn_on_count_mismatch(counts)

    async def aclear(self) -> None:
        async with self:
            await self.client.asubmit(CLEAR_SCRIPT, timeout_ms=LOAD_TIMEOUT_MS)

    async def __aenter__(self) -> "GremlinLoader":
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
                f"The compose file bind-mounts data/raw into the gremlin-server container."
            )

    async def _aprobe_mount(self) -> None:
        rows = await self.client.asubmit(MOUNT_PROBE_SCRIPT, timeout_ms=60_000)
        readable = bool(rows and isinstance(rows[0], dict) and rows[0].get("readable"))
        if not readable:
            raise RuntimeError(
                f"gremlin-server cannot read {DATASET_CONTAINER_ROOT} inside the container. "
                f"Check the ../data/raw bind mount in docker/gremlin.compose.yml and that the "
                f"container was started from that compose file."
            )

    def _warn_on_count_mismatch(self, counts: dict[str, int]) -> None:
        for entity, actual in counts.items():
            expected = EXPECTED_COUNTS_SF1.get(entity)
            if expected is not None and actual != expected:
                printer.warning(f"{entity}: loaded {actual:,}, expected {expected:,} (count mismatch vs EXPECTED_COUNTS_SF1)")
