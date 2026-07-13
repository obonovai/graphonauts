"""Build the nebula-importer v4 YAML configuration from LDBC CSV layout.

The importer's configuration is data, not code -- there is one entry under
``sources:`` per CSV file, each declaring which tag and/or edge that file
populates, which CSV column carries the VID, and how to project the
remaining columns into NebulaGraph property values. This module enumerates
the LDBC SNB Interactive v1 schema in the
``CsvCompositeMergeForeign-StringDateFormatter`` archive layout and renders the
matching ``config.yaml`` via PyYAML.

Three pieces of LDBC CSV layout drive every entry below:

1. **Column indices are positional, header-presence is incidental.** LDBC
   CSVs ship with header rows (``id|firstName|...``), and the importer's
   ``withHeader: true`` skips them; data rows are then indexed from 0. The
   index numbers in the source specs match the data-row layout, not the
   header.

2. **Inline foreign-key columns produce extra edges from the same source.**
   Person's row carries a ``place`` column (LDBC city FK) -- the importer
   maps this into both the ``Person`` tag's properties AND a
   ``PERSON_IS_LOCATED_IN`` edge in one CSV pass. Post's row produces three
   such edges (``POST_HAS_CREATOR``, ``CONTAINER_OF``, ``POST_IS_LOCATED_IN``)
   from the same input row. The importer supports this via multiple ``tags``
   and/or ``edges`` blocks under one ``sources`` entry; the load is a
   single sequential read per file, regardless of how many entities it
   feeds.

3. **Optional FK columns are skipped via ``filter.expr``.** Continents have
   no parent place, root TagClasses no parent class, and Comments reply to
   exactly one of Post / Comment (the other column is empty). The importer's
   ``filter.expr: Record[<col>] != ""`` form skips rows where the FK is
   absent so the importer doesn't try to insert an edge with a malformed
   destination VID like ``post_``.

The ``CONTAINER_OF`` edge needs a moment of explanation: NebulaGraph edges
are directed, and CONTAINER_OF goes ``Forum -> Post`` semantically (a forum
*contains* posts). The post CSV has ``forumId`` in column 9 and ``id`` in
column 0; from the row's perspective, the edge source is the forum (column
9) and the destination is the post (column 0). The importer's ``src`` /
``dst`` blocks describe graph direction, not CSV authorship.
"""

from dataclasses import dataclass, field
from typing import Any, Final

import yaml

from graphonauts.adapters.nebulagraph import (
    DATASET_CONTAINER_ROOT,
    GRAPHD_CONTAINER_ADDRESSES,
    PASSWORD,
    SPACE_NAME,
    STAGED_CONTAINER_ROOT,
    USERNAME,
)
from graphonauts.adapters.nebulagraph._shared.schema import (
    EDGE_DDL,
    HOOKS_BEFORE_WAIT_SECONDS,
    SPACE_DDL,
    TAG_DDL,
    USE_SPACE_DDL,
    VID_PREFIX,
)

# ---------------------------------------------------------------------------
# Temporal CSV staging. NebulaGraph's DATETIME rejects the archive's ``+0000``
# offset and nebula-importer has no per-value transform, so the loader writes
# offset-stripped copies of these files (see ``load._stage_temporal_csvs``) and
# the importer reads them from ``STAGED_CONTAINER_ROOT``. The value is the tuple
# of 0-based column indices holding an offset-bearing datetime (``birthday`` is
# an offset-free calendar date and needs no stripping). This one map drives both
# the stripping transform and the per-source path selection below.
# ---------------------------------------------------------------------------

STAGED_TEMPORAL_COLUMNS: Final[dict[str, tuple[int, ...]]] = {
    "dynamic/person_0_0.csv": (5,),
    "dynamic/forum_0_0.csv": (2,),
    "dynamic/post_0_0.csv": (2,),
    "dynamic/comment_0_0.csv": (1,),
    "dynamic/person_knows_person_0_0.csv": (2,),
    "dynamic/person_likes_post_0_0.csv": (2,),
    "dynamic/person_likes_comment_0_0.csv": (2,),
    "dynamic/forum_hasMember_person_0_0.csv": (2,),
}
_STAGED_RELPATHS: Final[frozenset[str]] = frozenset(STAGED_TEMPORAL_COLUMNS)

# ---------------------------------------------------------------------------
# Typed source specifications
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PropMap:
    """One CSV column -> one NebulaGraph property.

    Property types in this codebase are restricted to the small set the
    importer maps cleanly: STRING for variable-length strings, INT for
    timestamp/numeric columns (stored as INT64 per the tag/edge schema in
    schema.py). Nullable columns provide ``null_value=""`` so empty CSV
    cells produce real NULLs rather than ``""`` strings.
    """

    name: str
    nebula_type: str
    csv_index: int
    nullable: bool = False
    null_value: str = ""

    def to_yaml(self) -> dict[str, Any]:
        node: dict[str, Any] = {
            "name": self.name,
            "type": self.nebula_type,
            "index": self.csv_index,
        }
        if self.nullable:
            node["nullable"] = True
            node["nullValue"] = self.null_value
        return node


@dataclass(frozen=True)
class TagMap:
    """One tag emission off a source CSV."""

    name: str
    vid_col_index: int
    vid_prefix: str
    props: list[PropMap]

    def to_yaml(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "id": {
                "type": "STRING",
                "concatItems": [self.vid_prefix, self.vid_col_index],
            },
            "props": [p.to_yaml() for p in self.props],
        }


@dataclass(frozen=True)
class EdgeMap:
    """One edge emission off a source CSV.

    ``filter_expr`` corresponds to the importer's ``filter.expr`` field --
    a one-line predicate over ``Record[i]`` evaluated per row, with truthy
    rows kept. We use it exclusively to skip rows where the destination FK
    column is empty (continents, root tagclass, replyOf-the-other-type).
    """

    name: str
    src_col_index: int
    src_prefix: str
    dst_col_index: int
    dst_prefix: str
    props: list[PropMap] = field(default_factory=list)
    filter_expr: str | None = None

    def to_yaml(self) -> dict[str, Any]:
        node: dict[str, Any] = {
            "name": self.name,
            "src": {
                "id": {
                    "type": "STRING",
                    "concatItems": [self.src_prefix, self.src_col_index],
                },
            },
            "dst": {
                "id": {
                    "type": "STRING",
                    "concatItems": [self.dst_prefix, self.dst_col_index],
                },
            },
        }
        if self.props:
            node["props"] = [p.to_yaml() for p in self.props]
        if self.filter_expr is not None:
            node["filter"] = {"expr": self.filter_expr}
        return node


@dataclass(frozen=True)
class Source:
    """One CSV file = one importer source entry.

    ``csv_relpath`` is relative to the dataset root inside the importer
    container (built from ``DATASET_CONTAINER_ROOT``). ``batch`` overrides
    the global manager.batch for this source; the LDBC SNB files have very
    different row counts (TagClass: 71 rows, Comment: 2 M rows) and a
    fixed global batch underused / oversaturated the importer accordingly.
    """

    csv_relpath: str
    batch: int
    tags: list[TagMap] = field(default_factory=list)
    edges: list[EdgeMap] = field(default_factory=list)

    def to_yaml(self) -> dict[str, Any]:
        # Temporal-bearing files are read from the staged (offset-stripped) copy;
        # every other CSV is read straight from the read-only archive mount.
        root = STAGED_CONTAINER_ROOT if self.csv_relpath in _STAGED_RELPATHS else DATASET_CONTAINER_ROOT
        node: dict[str, Any] = {
            "path": f"{root}/{self.csv_relpath}",
            "batch": self.batch,
            "csv": {
                "delimiter": "|",
                "withHeader": True,
                "lazyQuotes": False,
            },
        }
        if self.tags:
            node["tags"] = [t.to_yaml() for t in self.tags]
        if self.edges:
            node["edges"] = [e.to_yaml() for e in self.edges]
        return node


# ---------------------------------------------------------------------------
# Per-prefix shortcut bindings -- keep the source list readable.
# ---------------------------------------------------------------------------

_PERSON = VID_PREFIX["Person"]
_FORUM = VID_PREFIX["Forum"]
_POST = VID_PREFIX["Post"]
_COMMENT = VID_PREFIX["Comment"]
_TAG = VID_PREFIX["Tag"]
_TAGCLASS = VID_PREFIX["TagClass"]
_PLACE = VID_PREFIX["Place"]
_ORG = VID_PREFIX["Organisation"]


# ---------------------------------------------------------------------------
# Per-source batch sizes. Larger files use a larger batch to amortize the
# round-trip overhead; very small static files (TagClass = 71 rows) stick
# with the smaller default so they don't spawn fewer-than-one batches.
# ---------------------------------------------------------------------------

_BATCH_LARGE = 1024
_BATCH_MEDIUM = 512
_BATCH_SMALL = 128


# ---------------------------------------------------------------------------
# Source list -- 18 CSVs total feeding 8 tags + 23 edges.
#
# Vertex CSVs (8) carry their primary tag plus 1-3 inline FK edges:
#   Person.place        -> PERSON_IS_LOCATED_IN
#   Forum.moderator     -> HAS_MODERATOR
#   Post.creator        -> POST_HAS_CREATOR
#   Post.forumId        -> CONTAINER_OF (forum -> post; src/dst reversed)
#   Post.place          -> POST_IS_LOCATED_IN
#   Comment.creator     -> COMMENT_HAS_CREATOR
#   Comment.place       -> COMMENT_IS_LOCATED_IN
#   Comment.replyOfPost -> REPLY_OF_POST (filtered when empty)
#   Comment.replyOfComment -> REPLY_OF_COMMENT (filtered when empty)
#   Place.isPartOf      -> PLACE_IS_PART_OF (filtered for continents)
#   Tag.hasType         -> HAS_TYPE
#   TagClass.isSubclassOf -> IS_SUBCLASS_OF (filtered for root)
#   Organisation.place  -> ORGANISATION_IS_LOCATED_IN
#
# Edge CSVs (10) are the standalone junction files (KNOWS, LIKES_POST, ...)
# ---------------------------------------------------------------------------


def _person_props() -> list[PropMap]:
    return [
        PropMap("firstName", "STRING", 1),
        PropMap("lastName", "STRING", 2),
        PropMap("gender", "STRING", 3),
        PropMap("birthday", "DATE", 4),
        PropMap("creationDate", "DATETIME", 5),
        PropMap("locationIP", "STRING", 6),
        PropMap("browserUsed", "STRING", 7),
        # email / language are semicolon-joined STRINGs in this archive variant.
        # The CsvCompositeMergeForeign person header ends
        # ``...|browserUsed|place|language|email`` -- language is index 9 and
        # email index 10 (``place`` at 8 is consumed as the
        # PERSON_IS_LOCATED_IN edge, not a Person property). Mapping ``email``
        # to 9 silently loads the language list into the email column.
        PropMap("email", "STRING", 10, nullable=True),
        PropMap("speaks", "STRING", 9, nullable=True),
    ]


def _forum_props() -> list[PropMap]:
    return [
        PropMap("title", "STRING", 1),
        PropMap("creationDate", "DATETIME", 2),
    ]


def _post_props() -> list[PropMap]:
    return [
        PropMap("imageFile", "STRING", 1, nullable=True),
        PropMap("creationDate", "DATETIME", 2),
        PropMap("locationIP", "STRING", 3),
        PropMap("browserUsed", "STRING", 4),
        PropMap("postLanguage", "STRING", 5, nullable=True),
        PropMap("content", "STRING", 6, nullable=True),
        PropMap("length", "INT", 7),
    ]


def _comment_props() -> list[PropMap]:
    return [
        PropMap("creationDate", "DATETIME", 1),
        PropMap("locationIP", "STRING", 2),
        PropMap("browserUsed", "STRING", 3),
        PropMap("content", "STRING", 4, nullable=True),
        PropMap("length", "INT", 5),
    ]


def _tag_props() -> list[PropMap]:
    return [
        PropMap("name", "STRING", 1),
        PropMap("url", "STRING", 2),
    ]


def _tagclass_props() -> list[PropMap]:
    return [
        PropMap("name", "STRING", 1),
        PropMap("url", "STRING", 2),
    ]


def _place_props() -> list[PropMap]:
    return [
        PropMap("name", "STRING", 1),
        PropMap("url", "STRING", 2),
        PropMap("placeType", "STRING", 3),
    ]


def _organisation_props() -> list[PropMap]:
    return [
        PropMap("name", "STRING", 2),
        PropMap("url", "STRING", 3),
        PropMap("organisationType", "STRING", 1),
    ]


def build_sources() -> list[Source]:
    """The complete source list in the order the importer reads them.

    Order matters operationally for two reasons: (1) the storage layer
    benefits from inserting vertices before their incident edges (an edge
    insert against a missing VID does not fail in NebulaGraph but does
    record a dangling pointer that lookups later have to skip), and
    (2) per-entity timing parsing in the loader reads importer log lines
    in their emission order, so the natural ``vertices -> junction files
    -> edge files`` flow lines up with the canonical entity ordering in
    ``base/ldbc_snb.py``.
    """
    return [
        # --- Static vertex files (small, run first) ---
        Source(
            "static/place_0_0.csv",
            _BATCH_SMALL,
            tags=[TagMap("Place", 0, _PLACE, _place_props())],
            edges=[
                EdgeMap(
                    "PLACE_IS_PART_OF",
                    src_col_index=0,
                    src_prefix=_PLACE,
                    dst_col_index=4,
                    dst_prefix=_PLACE,
                    filter_expr='Record[4] != ""',
                )
            ],
        ),
        Source(
            "static/tagclass_0_0.csv",
            _BATCH_SMALL,
            tags=[TagMap("TagClass", 0, _TAGCLASS, _tagclass_props())],
            edges=[
                EdgeMap(
                    "IS_SUBCLASS_OF",
                    src_col_index=0,
                    src_prefix=_TAGCLASS,
                    dst_col_index=3,
                    dst_prefix=_TAGCLASS,
                    filter_expr='Record[3] != ""',
                )
            ],
        ),
        Source(
            "static/tag_0_0.csv",
            _BATCH_SMALL,
            tags=[TagMap("Tag", 0, _TAG, _tag_props())],
            edges=[
                EdgeMap(
                    "HAS_TYPE",
                    src_col_index=0,
                    src_prefix=_TAG,
                    dst_col_index=3,
                    dst_prefix=_TAGCLASS,
                )
            ],
        ),
        Source(
            "static/organisation_0_0.csv",
            _BATCH_SMALL,
            tags=[TagMap("Organisation", 0, _ORG, _organisation_props())],
            edges=[
                EdgeMap(
                    "ORGANISATION_IS_LOCATED_IN",
                    src_col_index=0,
                    src_prefix=_ORG,
                    dst_col_index=4,
                    dst_prefix=_PLACE,
                )
            ],
        ),
        # --- Dynamic vertex files ---
        Source(
            "dynamic/person_0_0.csv",
            _BATCH_MEDIUM,
            tags=[TagMap("Person", 0, _PERSON, _person_props())],
            edges=[
                EdgeMap(
                    "PERSON_IS_LOCATED_IN",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=8,
                    dst_prefix=_PLACE,
                )
            ],
        ),
        Source(
            "dynamic/forum_0_0.csv",
            _BATCH_MEDIUM,
            tags=[TagMap("Forum", 0, _FORUM, _forum_props())],
            edges=[
                EdgeMap(
                    "HAS_MODERATOR",
                    src_col_index=0,
                    src_prefix=_FORUM,
                    dst_col_index=3,
                    dst_prefix=_PERSON,
                )
            ],
        ),
        Source(
            "dynamic/post_0_0.csv",
            _BATCH_LARGE,
            tags=[TagMap("Post", 0, _POST, _post_props())],
            edges=[
                EdgeMap(
                    "POST_HAS_CREATOR",
                    src_col_index=0,
                    src_prefix=_POST,
                    dst_col_index=8,
                    dst_prefix=_PERSON,
                ),
                EdgeMap(
                    # Forum -> Post in graph terms; the row's forumId is
                    # src, the row's id is dst.
                    "CONTAINER_OF",
                    src_col_index=9,
                    src_prefix=_FORUM,
                    dst_col_index=0,
                    dst_prefix=_POST,
                ),
                EdgeMap(
                    "POST_IS_LOCATED_IN",
                    src_col_index=0,
                    src_prefix=_POST,
                    dst_col_index=10,
                    dst_prefix=_PLACE,
                ),
            ],
        ),
        Source(
            "dynamic/comment_0_0.csv",
            _BATCH_LARGE,
            tags=[TagMap("Comment", 0, _COMMENT, _comment_props())],
            edges=[
                EdgeMap(
                    "COMMENT_HAS_CREATOR",
                    src_col_index=0,
                    src_prefix=_COMMENT,
                    dst_col_index=6,
                    dst_prefix=_PERSON,
                ),
                EdgeMap(
                    "COMMENT_IS_LOCATED_IN",
                    src_col_index=0,
                    src_prefix=_COMMENT,
                    dst_col_index=7,
                    dst_prefix=_PLACE,
                ),
                EdgeMap(
                    "REPLY_OF_POST",
                    src_col_index=0,
                    src_prefix=_COMMENT,
                    dst_col_index=8,
                    dst_prefix=_POST,
                    filter_expr='Record[8] != ""',
                ),
                EdgeMap(
                    "REPLY_OF_COMMENT",
                    src_col_index=0,
                    src_prefix=_COMMENT,
                    dst_col_index=9,
                    dst_prefix=_COMMENT,
                    filter_expr='Record[9] != ""',
                ),
            ],
        ),
        # --- Standalone edge files ---
        Source(
            "dynamic/person_knows_person_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "KNOWS",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=1,
                    dst_prefix=_PERSON,
                    props=[PropMap("creationDate", "DATETIME", 2)],
                )
            ],
        ),
        Source(
            "dynamic/person_likes_post_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "LIKES_POST",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=1,
                    dst_prefix=_POST,
                    props=[PropMap("creationDate", "DATETIME", 2)],
                )
            ],
        ),
        Source(
            "dynamic/person_likes_comment_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "LIKES_COMMENT",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=1,
                    dst_prefix=_COMMENT,
                    props=[PropMap("creationDate", "DATETIME", 2)],
                )
            ],
        ),
        Source(
            "dynamic/person_hasInterest_tag_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "HAS_INTEREST",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=1,
                    dst_prefix=_TAG,
                )
            ],
        ),
        Source(
            "dynamic/person_studyAt_organisation_0_0.csv",
            _BATCH_MEDIUM,
            edges=[
                EdgeMap(
                    "STUDY_AT",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=1,
                    dst_prefix=_ORG,
                    props=[PropMap("classYear", "INT", 2)],
                )
            ],
        ),
        Source(
            "dynamic/person_workAt_organisation_0_0.csv",
            _BATCH_MEDIUM,
            edges=[
                EdgeMap(
                    "WORK_AT",
                    src_col_index=0,
                    src_prefix=_PERSON,
                    dst_col_index=1,
                    dst_prefix=_ORG,
                    props=[PropMap("workFrom", "INT", 2)],
                )
            ],
        ),
        Source(
            "dynamic/forum_hasMember_person_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "HAS_MEMBER",
                    src_col_index=0,
                    src_prefix=_FORUM,
                    dst_col_index=1,
                    dst_prefix=_PERSON,
                    props=[PropMap("joinDate", "DATETIME", 2)],
                )
            ],
        ),
        Source(
            "dynamic/forum_hasTag_tag_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "FORUM_HAS_TAG",
                    src_col_index=0,
                    src_prefix=_FORUM,
                    dst_col_index=1,
                    dst_prefix=_TAG,
                )
            ],
        ),
        Source(
            "dynamic/post_hasTag_tag_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "POST_HAS_TAG",
                    src_col_index=0,
                    src_prefix=_POST,
                    dst_col_index=1,
                    dst_prefix=_TAG,
                )
            ],
        ),
        Source(
            "dynamic/comment_hasTag_tag_0_0.csv",
            _BATCH_LARGE,
            edges=[
                EdgeMap(
                    "COMMENT_HAS_TAG",
                    src_col_index=0,
                    src_prefix=_COMMENT,
                    dst_col_index=1,
                    dst_prefix=_TAG,
                )
            ],
        ),
    ]


# ---------------------------------------------------------------------------
# Manager / client / log blocks
# ---------------------------------------------------------------------------

# Two before-groups: (1) create the space, wait for partition placement;
# (2) USE the space and create every tag / edge type, wait for the second
# heartbeat tick before any source insert runs. Splitting the wait between
# the two groups guarantees the second wait covers schema (not just space)
# propagation; collapsing them into one group sometimes races at SF10+.
_HOOKS_BEFORE: Final[list[dict[str, Any]]] = [
    {"statements": [SPACE_DDL], "wait": f"{HOOKS_BEFORE_WAIT_SECONDS}s"},
    {
        "statements": [USE_SPACE_DDL, *TAG_DDL.values(), *EDGE_DDL.values()],
        "wait": f"{HOOKS_BEFORE_WAIT_SECONDS}s",
    },
]

_DEFAULT_BATCH = 512
_DEFAULT_READER_CONCURRENCY = 16
_DEFAULT_IMPORTER_CONCURRENCY = 64
_DEFAULT_CONCURRENCY_PER_ADDRESS = 16


def build_config() -> dict[str, Any]:
    """Render the full importer config as a Python dict.

    Returned dict is YAML-serialisable: only strings, ints, bools, lists,
    and dicts (no datetimes, no tuples, no custom classes). The loader's
    YAML emission goes through ``yaml.safe_dump`` so it stays portable
    across nebula-importer minor versions.
    """
    return {
        "client": {
            "version": "v3",
            "address": ",".join(GRAPHD_CONTAINER_ADDRESSES),
            "user": USERNAME,
            "password": PASSWORD,
            "concurrencyPerAddress": _DEFAULT_CONCURRENCY_PER_ADDRESS,
            "retry": 3,
            "retryInitialInterval": "1s",
        },
        "manager": {
            "spaceName": SPACE_NAME,
            "batch": _DEFAULT_BATCH,
            "readerConcurrency": _DEFAULT_READER_CONCURRENCY,
            "importerConcurrency": _DEFAULT_IMPORTER_CONCURRENCY,
            "statsInterval": "10s",
            "hooks": {"before": _HOOKS_BEFORE},
        },
        "log": {
            "level": "INFO",
            "console": True,
        },
        "sources": [s.to_yaml() for s in build_sources()],
    }


def build_yaml() -> str:
    """Serialise ``build_config()`` to a YAML string the importer accepts.

    ``default_flow_style=False`` keeps the output as block YAML (one key
    per line), which is the form every nebula-importer example uses and
    the form most readable in diffs when the YAML is regenerated.
    """
    rendered: str = yaml.safe_dump(build_config(), default_flow_style=False, sort_keys=False)
    return rendered
