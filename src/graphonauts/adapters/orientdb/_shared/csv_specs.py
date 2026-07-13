"""LDBC SNB Interactive v1 CSV layouts for the OrientDB bulk loader.

The CsvCompositeMergeForeign variant the OrientDB adapter consumes (see
:data:`graphonauts.adapters.orientdb.CSV_VARIANT`) bundles per-entity foreign
keys directly into each vertex's pipe-delimited row. Person carries
``place`` as its FK to ``Place``; Post carries ``creator``, ``forumId``,
``place`` for its three outgoing relationships; Comment carries ``creator``,
``place``, plus exactly one of ``replyOfPost`` / ``replyOfComment``
indicating which kind of parent the reply targets. The MergeForeign half of
the variant name additionally merges Person's multi-valued ``email`` and
``language`` columns into the same row as semicolon-separated strings,
which the Person transform splits back into Python lists for OrientDB's
``EMBEDDEDLIST STRING`` properties.

Two kinds of specs live here:

* :class:`VertexSpec` -- one per LDBC vertex class. Describes the CSV
  file, its positional column layout (the loader skips the on-disk header
  and reads positionally to avoid ambiguity with duplicate ``Person.id``
  header columns in ``person_knows_person_0_0.csv``), which columns become
  vertex properties, and the per-column dtype the transform coerces to.
  FK columns are deliberately omitted from the property list -- they
  resurface as edges in the second-pass edge phase.

* :class:`EdgeSpec` -- one per ``EXPECTED_COUNTS_SF1`` edge key.
  Declares the source CSV, the source-id column (often the same row's
  own ``id`` for within-CSV edges, or a junction column like ``person``
  for junction CSVs), the destination-id column, both endpoints' vertex
  classes for RID-map lookup, optional edge-property columns, and an
  ``optional`` flag that lets the loader skip rows where the FK is empty
  (the Comment.replyOf split and the static-CSV self-references for the
  Place root row use this).

The loader resolves each edge row's FKs against the in-memory RID maps
built during vertex load, so the wire-level ``CREATE EDGE`` statement
carries pre-resolved ``#cluster:position`` literals on both endpoints --
no server-side index probe per edge, which is the central performance win
over OETL's edge transformer.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from graphonauts.base.temporal import normalise_rfc3339_offset


def _parse_dt(value: str) -> datetime:
    """ISO-8601 datetime string -> aware ``datetime`` for aioorient to encode.

    The StringDateFormatter archive ships ``creationDate`` / ``joinDate`` with a
    ``+0000`` offset; aioorient's typed-parameter encoder turns the resulting
    ``datetime`` into an OrientDB ``DATETIME`` (millisecond precision), so the
    instant is stored natively rather than as a raw epoch ``LONG``.
    """
    return datetime.fromisoformat(normalise_rfc3339_offset(value))


def _parse_date(value: str) -> date:
    """ISO-8601 date string (``1989-12-03``) -> ``date`` for OrientDB ``DATE``."""
    return date.fromisoformat(value)


def _split_or_empty(s: str | None) -> list[str]:
    """Split a semicolon-separated string into a list; empty/None -> ``[]``.

    Mirrors the helper in the ArangoDB loader so the two adapters land
    identical multi-valued shapes for Person ``email`` and ``language``."""
    if not s:
        return []
    return s.split(";")


# ---------------------------------------------------------------------------
# Positional column keys -- one constant per CSV file the loader touches.
# Kept in sync with src/graphonauts/adapters/arangodb/load.py so the two
# CsvCompositeMergeForeign-StringDateFormatter consumers cannot drift.
# ---------------------------------------------------------------------------

KEYS_PLACE = ["id", "name", "url", "type", "isPartOf"]
KEYS_TAGCLASS = ["id", "name", "url", "isSubclassOf"]
KEYS_TAG = ["id", "name", "url", "hasType"]
KEYS_ORGANISATION = ["id", "type", "name", "url", "place"]
KEYS_PERSON = [
    "id",
    "firstName",
    "lastName",
    "gender",
    "birthday",
    "creationDate",
    "locationIP",
    "browserUsed",
    "place",
    "language",
    "email",
]
KEYS_FORUM = ["id", "title", "creationDate", "moderator"]
KEYS_POST = [
    "id",
    "imageFile",
    "creationDate",
    "locationIP",
    "browserUsed",
    "language",
    "content",
    "length",
    "creator",
    "forumId",
    "place",
]
KEYS_COMMENT = [
    "id",
    "creationDate",
    "locationIP",
    "browserUsed",
    "content",
    "length",
    "creator",
    "place",
    "replyOfPost",
    "replyOfComment",
]
KEYS_KNOWS = ["start", "end", "creationDate"]
KEYS_HAS_INTEREST = ["person", "tag"]
KEYS_STUDY_AT = ["person", "organisation", "classYear"]
KEYS_WORK_AT = ["person", "organisation", "workFrom"]
KEYS_LIKES_POST = ["person", "post", "creationDate"]
KEYS_LIKES_COMMENT = ["person", "comment", "creationDate"]
KEYS_HAS_MEMBER = ["forum", "person", "joinDate"]
KEYS_FORUM_HAS_TAG = ["forum", "tag"]
KEYS_POST_HAS_TAG = ["post", "tag"]
KEYS_COMMENT_HAS_TAG = ["comment", "tag"]


# ---------------------------------------------------------------------------
# Vertex transforms -- raw CSV row dict -> property dict suitable for direct
# embedding in the multi-row INSERT statement's VALUES clause.
#
# FK columns (``place``, ``creator``, ``forumId``, ``replyOf*``, etc.) are
# stripped because they materialise later as edges. ``int(x)`` casts apply
# to the columns OrientDB will then store as LONG (ids and epoch-ms
# timestamps); empty strings on optional numeric columns coerce to either
# ``None`` (``Person.birthday`` is nullable in LDBC) or a sensible default
# (``length`` zero for empty Post / Comment bodies).
# ---------------------------------------------------------------------------


def _props_place(r: dict[str, str]) -> dict[str, Any]:
    return {"id": int(r["id"]), "name": r["name"], "url": r["url"], "type": r["type"]}


def _props_tagclass(r: dict[str, str]) -> dict[str, Any]:
    return {"id": int(r["id"]), "name": r["name"], "url": r["url"]}


def _props_tag(r: dict[str, str]) -> dict[str, Any]:
    return {"id": int(r["id"]), "name": r["name"], "url": r["url"]}


def _props_organisation(r: dict[str, str]) -> dict[str, Any]:
    return {"id": int(r["id"]), "type": r["type"], "name": r["name"], "url": r["url"]}


def _props_person(r: dict[str, str]) -> dict[str, Any]:
    return {
        "id": int(r["id"]),
        "firstName": r["firstName"],
        "lastName": r["lastName"],
        "gender": r["gender"],
        "birthday": _parse_date(r["birthday"]) if r["birthday"] else None,
        "creationDate": _parse_dt(r["creationDate"]),
        "locationIP": r["locationIP"],
        "browserUsed": r["browserUsed"],
        "language": _split_or_empty(r.get("language")),
        "email": _split_or_empty(r.get("email")),
    }


def _props_forum(r: dict[str, str]) -> dict[str, Any]:
    return {"id": int(r["id"]), "title": r["title"], "creationDate": _parse_dt(r["creationDate"])}


def _props_post(r: dict[str, str]) -> dict[str, Any]:
    return {
        "id": int(r["id"]),
        "imageFile": r["imageFile"],
        "creationDate": _parse_dt(r["creationDate"]),
        "locationIP": r["locationIP"],
        "browserUsed": r["browserUsed"],
        "language": r["language"],
        "content": r["content"],
        "length": int(r["length"]) if r["length"] else 0,
    }


def _props_comment(r: dict[str, str]) -> dict[str, Any]:
    return {
        "id": int(r["id"]),
        "creationDate": _parse_dt(r["creationDate"]),
        "locationIP": r["locationIP"],
        "browserUsed": r["browserUsed"],
        "content": r["content"],
        "length": int(r["length"]) if r["length"] else 0,
    }


@dataclass(frozen=True)
class VertexSpec:
    """One LDBC vertex CSV -> one OrientDB vertex class.

    The 8 specs below are independent of one another at the vertex level
    (FK columns become edges in a later phase), so the loader walks all
    eight in parallel via ``asyncio.gather`` to keep the default
    ``aioorient`` pool of eight connections saturated.
    """

    csv_relpath: str
    """Path under the dataset root, e.g. ``static/place_0_0.csv``."""

    class_name: str
    """OrientDB vertex class. Matches :data:`schema.VERTEX_CLASSES` exactly."""

    csv_keys: list[str]
    """Positional column layout of the source CSV. The loader skips the
    on-disk header line and maps row tuples by position against these
    names; position-based mapping handles ``Person.id``-duplicated headers
    in junction CSVs without per-file special-casing."""

    prop_keys: list[str]
    """Subset of :attr:`csv_keys` whose values become vertex properties.
    FK columns are deliberately absent here -- they reappear in the edge
    phase. Order is preserved into the ``INSERT INTO X (...) VALUES`` column
    list for stable wire encoding."""

    transform: Callable[[dict[str, str]], dict[str, Any]]
    """Maps one raw CSV row dict to a typed property dict. Strings stay
    strings, numeric columns coerce with ``int(...)``, multi-valued
    columns split on semicolons."""


VERTEX_SPECS: list[VertexSpec] = [
    VertexSpec(
        csv_relpath="static/place_0_0.csv",
        class_name="Place",
        csv_keys=KEYS_PLACE,
        prop_keys=["id", "name", "url", "type"],
        transform=_props_place,
    ),
    VertexSpec(
        csv_relpath="static/tagclass_0_0.csv",
        class_name="TagClass",
        csv_keys=KEYS_TAGCLASS,
        prop_keys=["id", "name", "url"],
        transform=_props_tagclass,
    ),
    VertexSpec(
        csv_relpath="static/tag_0_0.csv",
        class_name="Tag",
        csv_keys=KEYS_TAG,
        prop_keys=["id", "name", "url"],
        transform=_props_tag,
    ),
    VertexSpec(
        csv_relpath="static/organisation_0_0.csv",
        class_name="Organisation",
        csv_keys=KEYS_ORGANISATION,
        prop_keys=["id", "type", "name", "url"],
        transform=_props_organisation,
    ),
    VertexSpec(
        csv_relpath="dynamic/person_0_0.csv",
        class_name="Person",
        csv_keys=KEYS_PERSON,
        prop_keys=[
            "id",
            "firstName",
            "lastName",
            "gender",
            "birthday",
            "creationDate",
            "locationIP",
            "browserUsed",
            "language",
            "email",
        ],
        transform=_props_person,
    ),
    VertexSpec(
        csv_relpath="dynamic/forum_0_0.csv",
        class_name="Forum",
        csv_keys=KEYS_FORUM,
        prop_keys=["id", "title", "creationDate"],
        transform=_props_forum,
    ),
    VertexSpec(
        csv_relpath="dynamic/post_0_0.csv",
        class_name="Post",
        csv_keys=KEYS_POST,
        prop_keys=[
            "id",
            "imageFile",
            "creationDate",
            "locationIP",
            "browserUsed",
            "language",
            "content",
            "length",
        ],
        transform=_props_post,
    ),
    VertexSpec(
        csv_relpath="dynamic/comment_0_0.csv",
        class_name="Comment",
        csv_keys=KEYS_COMMENT,
        prop_keys=[
            "id",
            "creationDate",
            "locationIP",
            "browserUsed",
            "content",
            "length",
        ],
        transform=_props_comment,
    ),
]


# ---------------------------------------------------------------------------
# Edge specs. Declarative shape: every spec names the CSV, its column
# layout, the OrientDB edge class, the canonical EXPECTED_COUNTS_SF1 key
# (used as the per-step printer label), both endpoint vertex classes for
# RID-map lookup, the columns that hold the endpoint ids, the optional
# flag for nullable FKs, and any edge property columns.
#
# The loader walks every spec, streams its CSV in chunks, resolves each
# row's two ids against the appropriate RID maps, and ships chunks as
# ``BEGIN; CREATE EDGE FROM #X:Y TO #A:B [SET ...]; ...; COMMIT RETRY 100;``
# scripts. Splitting EDGE_DEFINITIONS shared OrientDB classes (LIKES,
# IS_LOCATED_IN, HAS_TAG, HAS_CREATOR, REPLY_OF) into separate specs by
# endpoint pair keeps the per-spec endpoint classes fixed -- the RID-map
# lookup needs to know exactly which vertex class each id belongs to.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EdgePropertyColumn:
    """One edge-typed property carried alongside the endpoint pair.

    ``csv_col`` is the source column; ``edge_prop`` is the OrientDB
    property name the loader writes via ``SET <edge_prop> = :p_<i>_<prop>``.
    ``dtype`` controls coercion: ``"long"`` casts the raw string with
    ``int()`` (integer-year fields ``classYear`` / ``workFrom``),
    ``"datetime"`` parses an ISO-8601 string into a ``datetime`` for OrientDB
    ``DATETIME`` storage (``creationDate`` / ``joinDate``), ``"string"`` keeps
    the value as-is.
    """

    csv_col: str
    edge_prop: str
    dtype: str  # "long" | "datetime" | "string"


@dataclass(frozen=True)
class EdgeSpec:
    """One LDBC edge file (or one within-vertex FK column) -> one OrientDB
    edge class.

    ``csv_relpath`` may point at a vertex CSV (within-CSV edges re-read the
    parent vertex CSV to extract the FK column) or a dedicated junction
    CSV. In both cases the loader uses :func:`_read_chunks` positionally
    against :attr:`csv_keys`, so the header line on disk is skipped and
    column position is the source of truth.
    """

    csv_relpath: str
    """Path under the dataset root."""

    csv_keys: list[str]
    """Positional column layout of the source CSV."""

    edge_class: str
    """OrientDB edge class name. Matches :data:`schema.EDGE_CLASSES`."""

    canonical_name: str
    """``EXPECTED_COUNTS_SF1`` key. Used as the loader's printer label and
    the eventual ``per_entity_seconds`` map key."""

    src_class: str
    """Vertex class of the source endpoint. Drives RID-map selection."""

    dst_class: str
    """Vertex class of the destination endpoint. Drives RID-map selection."""

    src_id_col: str
    """Column in :attr:`csv_keys` whose integer value is looked up in the
    ``src_class`` RID map to resolve the source endpoint."""

    dst_id_col: str
    """Column in :attr:`csv_keys` whose integer value is looked up in the
    ``dst_class`` RID map to resolve the destination endpoint."""

    optional: bool = False
    """When ``True``, rows whose ``dst_id_col`` is the empty string are
    skipped entirely (no edge emitted). LDBC's ``Comment.replyOf`` split
    is the canonical case: every comment replies either to a post or to
    another comment, never both, so each row contributes to exactly one
    of the two ``REPLY_OF`` specs and contributes nothing to the other."""

    props: list[EdgePropertyColumn] = field(default_factory=list)
    """Optional edge properties. Currently used by ``KNOWS.creationDate``,
    ``LIKES_*.creationDate``, ``STUDY_AT.classYear``, ``WORK_AT.workFrom``,
    and ``HAS_MEMBER.joinDate``."""


# Within-CSV edges: re-read the parent vertex CSV, emit one edge per row
# from the vertex's ``id`` to the FK column's target id.
WITHIN_CSV_EDGE_SPECS: list[EdgeSpec] = [
    EdgeSpec(
        csv_relpath="static/place_0_0.csv",
        csv_keys=KEYS_PLACE,
        edge_class="PLACE_IS_PART_OF",
        canonical_name="PLACE_IS_PART_OF",
        src_class="Place",
        dst_class="Place",
        src_id_col="id",
        dst_id_col="isPartOf",
        optional=True,  # The root continent rows leave isPartOf empty.
    ),
    EdgeSpec(
        csv_relpath="static/tagclass_0_0.csv",
        csv_keys=KEYS_TAGCLASS,
        edge_class="IS_SUBCLASS_OF",
        canonical_name="IS_SUBCLASS_OF",
        src_class="TagClass",
        dst_class="TagClass",
        src_id_col="id",
        dst_id_col="isSubclassOf",
        optional=True,  # The root TagClass row (Thing) leaves isSubclassOf empty.
    ),
    EdgeSpec(
        csv_relpath="static/tag_0_0.csv",
        csv_keys=KEYS_TAG,
        edge_class="HAS_TYPE",
        canonical_name="HAS_TYPE",
        src_class="Tag",
        dst_class="TagClass",
        src_id_col="id",
        dst_id_col="hasType",
    ),
    EdgeSpec(
        csv_relpath="static/organisation_0_0.csv",
        csv_keys=KEYS_ORGANISATION,
        edge_class="ORGANISATION_IS_LOCATED_IN",
        canonical_name="ORGANISATION_IS_LOCATED_IN",
        src_class="Organisation",
        dst_class="Place",
        src_id_col="id",
        dst_id_col="place",
    ),
    EdgeSpec(
        csv_relpath="dynamic/person_0_0.csv",
        csv_keys=KEYS_PERSON,
        edge_class="PERSON_IS_LOCATED_IN",
        canonical_name="PERSON_IS_LOCATED_IN",
        src_class="Person",
        dst_class="Place",
        src_id_col="id",
        dst_id_col="place",
    ),
    EdgeSpec(
        csv_relpath="dynamic/forum_0_0.csv",
        csv_keys=KEYS_FORUM,
        edge_class="HAS_MODERATOR",
        canonical_name="HAS_MODERATOR",
        src_class="Forum",
        dst_class="Person",
        src_id_col="id",
        dst_id_col="moderator",
    ),
    EdgeSpec(
        csv_relpath="dynamic/post_0_0.csv",
        csv_keys=KEYS_POST,
        edge_class="POST_HAS_CREATOR",
        canonical_name="POST_HAS_CREATOR",
        src_class="Post",
        dst_class="Person",
        src_id_col="id",
        dst_id_col="creator",
    ),
    EdgeSpec(
        csv_relpath="dynamic/post_0_0.csv",
        csv_keys=KEYS_POST,
        edge_class="CONTAINER_OF",
        canonical_name="CONTAINER_OF",
        # CONTAINER_OF points Forum -> Post; the source-id column in the
        # Post CSV is therefore ``forumId``, and the destination is the
        # Post's own ``id``. The loader's RID-map lookup uses the spec's
        # src/dst classes directly, so this asymmetric direction is just
        # a configuration choice -- no special case in the writer.
        src_class="Forum",
        dst_class="Post",
        src_id_col="forumId",
        dst_id_col="id",
    ),
    EdgeSpec(
        csv_relpath="dynamic/post_0_0.csv",
        csv_keys=KEYS_POST,
        edge_class="POST_IS_LOCATED_IN",
        canonical_name="POST_IS_LOCATED_IN",
        src_class="Post",
        dst_class="Place",
        src_id_col="id",
        dst_id_col="place",
    ),
    EdgeSpec(
        csv_relpath="dynamic/comment_0_0.csv",
        csv_keys=KEYS_COMMENT,
        edge_class="COMMENT_HAS_CREATOR",
        canonical_name="COMMENT_HAS_CREATOR",
        src_class="Comment",
        dst_class="Person",
        src_id_col="id",
        dst_id_col="creator",
    ),
    EdgeSpec(
        csv_relpath="dynamic/comment_0_0.csv",
        csv_keys=KEYS_COMMENT,
        edge_class="COMMENT_IS_LOCATED_IN",
        canonical_name="COMMENT_IS_LOCATED_IN",
        src_class="Comment",
        dst_class="Place",
        src_id_col="id",
        dst_id_col="place",
    ),
    EdgeSpec(
        csv_relpath="dynamic/comment_0_0.csv",
        csv_keys=KEYS_COMMENT,
        edge_class="REPLY_OF_POST",
        canonical_name="REPLY_OF_POST",
        src_class="Comment",
        dst_class="Post",
        src_id_col="id",
        dst_id_col="replyOfPost",
        optional=True,
    ),
    EdgeSpec(
        csv_relpath="dynamic/comment_0_0.csv",
        csv_keys=KEYS_COMMENT,
        edge_class="REPLY_OF_COMMENT",
        canonical_name="REPLY_OF_COMMENT",
        src_class="Comment",
        dst_class="Comment",
        src_id_col="id",
        dst_id_col="replyOfComment",
        optional=True,
    ),
]


# Junction-CSV edges: one row -> one edge, source and destination ids come
# from their own positional columns. May carry edge properties.
JUNCTION_EDGE_SPECS: list[EdgeSpec] = [
    EdgeSpec(
        csv_relpath="dynamic/person_knows_person_0_0.csv",
        csv_keys=KEYS_KNOWS,
        edge_class="KNOWS",
        canonical_name="KNOWS",
        src_class="Person",
        dst_class="Person",
        src_id_col="start",
        dst_id_col="end",
        props=[EdgePropertyColumn("creationDate", "creationDate", "datetime")],
    ),
    EdgeSpec(
        csv_relpath="dynamic/person_likes_post_0_0.csv",
        csv_keys=KEYS_LIKES_POST,
        edge_class="LIKES_POST",
        canonical_name="LIKES_POST",
        src_class="Person",
        dst_class="Post",
        src_id_col="person",
        dst_id_col="post",
        props=[EdgePropertyColumn("creationDate", "creationDate", "datetime")],
    ),
    EdgeSpec(
        csv_relpath="dynamic/person_likes_comment_0_0.csv",
        csv_keys=KEYS_LIKES_COMMENT,
        edge_class="LIKES_COMMENT",
        canonical_name="LIKES_COMMENT",
        src_class="Person",
        dst_class="Comment",
        src_id_col="person",
        dst_id_col="comment",
        props=[EdgePropertyColumn("creationDate", "creationDate", "datetime")],
    ),
    EdgeSpec(
        csv_relpath="dynamic/person_hasInterest_tag_0_0.csv",
        csv_keys=KEYS_HAS_INTEREST,
        edge_class="HAS_INTEREST",
        canonical_name="HAS_INTEREST",
        src_class="Person",
        dst_class="Tag",
        src_id_col="person",
        dst_id_col="tag",
    ),
    EdgeSpec(
        csv_relpath="dynamic/person_studyAt_organisation_0_0.csv",
        csv_keys=KEYS_STUDY_AT,
        edge_class="STUDY_AT",
        canonical_name="STUDY_AT",
        src_class="Person",
        dst_class="Organisation",
        src_id_col="person",
        dst_id_col="organisation",
        props=[EdgePropertyColumn("classYear", "classYear", "long")],
    ),
    EdgeSpec(
        csv_relpath="dynamic/person_workAt_organisation_0_0.csv",
        csv_keys=KEYS_WORK_AT,
        edge_class="WORK_AT",
        canonical_name="WORK_AT",
        src_class="Person",
        dst_class="Organisation",
        src_id_col="person",
        dst_id_col="organisation",
        props=[EdgePropertyColumn("workFrom", "workFrom", "long")],
    ),
    EdgeSpec(
        csv_relpath="dynamic/forum_hasMember_person_0_0.csv",
        csv_keys=KEYS_HAS_MEMBER,
        edge_class="HAS_MEMBER",
        canonical_name="HAS_MEMBER",
        src_class="Forum",
        dst_class="Person",
        src_id_col="forum",
        dst_id_col="person",
        props=[EdgePropertyColumn("joinDate", "joinDate", "datetime")],
    ),
    EdgeSpec(
        csv_relpath="dynamic/forum_hasTag_tag_0_0.csv",
        csv_keys=KEYS_FORUM_HAS_TAG,
        edge_class="FORUM_HAS_TAG",
        canonical_name="FORUM_HAS_TAG",
        src_class="Forum",
        dst_class="Tag",
        src_id_col="forum",
        dst_id_col="tag",
    ),
    EdgeSpec(
        csv_relpath="dynamic/post_hasTag_tag_0_0.csv",
        csv_keys=KEYS_POST_HAS_TAG,
        edge_class="POST_HAS_TAG",
        canonical_name="POST_HAS_TAG",
        src_class="Post",
        dst_class="Tag",
        src_id_col="post",
        dst_id_col="tag",
    ),
    EdgeSpec(
        csv_relpath="dynamic/comment_hasTag_tag_0_0.csv",
        csv_keys=KEYS_COMMENT_HAS_TAG,
        edge_class="COMMENT_HAS_TAG",
        canonical_name="COMMENT_HAS_TAG",
        src_class="Comment",
        dst_class="Tag",
        src_id_col="comment",
        dst_id_col="tag",
    ),
]
