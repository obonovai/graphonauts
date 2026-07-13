"""ArangoDB schema for the LDBC SNB Interactive v1 dataset.

Each vertex label maps to a **document collection** and each LDBC SNB
relationship type maps to its own **edge collection**. Edge collections
carry only ``_from`` / ``_to`` and edge properties; vertex documents carry
the entity's own properties (including multi-valued ``email`` /
``language`` arrays for Person, derived from the
``CsvCompositeMergeForeign`` variant's semicolon-separated lists).

Naming convention:

- Vertex collections: PascalCase (``Person``, ``Forum``) -- matches LDBC
  label names.
- Edge collections: ``snake_case`` (``knows``, ``has_member``) -- matches
  the relational style of edge predicate names.

A named graph (``graphonauts``) is created post-load; it's metadata only
(no data duplication) and lets AQL queries use ``GRAPH "graphonauts"``
syntax for traversals.

Indices are load-time (see docs/loading/arangodb.md, "Index strategy").
ArangoDB auto-creates a unique hash index on ``_key`` for every
collection, so vertex-id lookups during edge ingest aren't a concern
(edges use composed ``_id`` directly -- ``"Person/933"`` -- with no MATCH
lookups). The explicit secondary indices below cover read-side queries
(Q-S3 indexed range, Q-M1 sort with index, etc.).
"""

# ---------------------------------------------------------------------------
# Vertex (document) collections
# ---------------------------------------------------------------------------

VERTEX_COLLECTIONS: list[str] = [
    "Person",
    "Forum",
    "Post",
    "Comment",
    "Tag",
    "TagClass",
    "Place",
    "Organisation",
]


# ---------------------------------------------------------------------------
# Edge collections + named-graph definitions. Each edge collection has a
# canonical ``EDGE_KEY`` matching the EXPECTED_COUNTS_SF1 entry name (used
# by the verify queries) and a tuple ``(from_collection, to_collection)``
# for the named-graph edge definition.
# ---------------------------------------------------------------------------

EDGE_DEFINITIONS: list[tuple[str, str, str, str]] = [
    # (collection, EXPECTED_COUNTS key, from, to)
    ("knows", "KNOWS", "Person", "Person"),
    ("likes_post", "LIKES_POST", "Person", "Post"),
    ("likes_comment", "LIKES_COMMENT", "Person", "Comment"),
    ("has_interest", "HAS_INTEREST", "Person", "Tag"),
    ("study_at", "STUDY_AT", "Person", "Organisation"),
    ("work_at", "WORK_AT", "Person", "Organisation"),
    ("person_is_located_in", "PERSON_IS_LOCATED_IN", "Person", "Place"),
    ("has_moderator", "HAS_MODERATOR", "Forum", "Person"),
    ("has_member", "HAS_MEMBER", "Forum", "Person"),
    ("container_of", "CONTAINER_OF", "Forum", "Post"),
    ("forum_has_tag", "FORUM_HAS_TAG", "Forum", "Tag"),
    ("post_has_tag", "POST_HAS_TAG", "Post", "Tag"),
    ("post_has_creator", "POST_HAS_CREATOR", "Post", "Person"),
    ("post_is_located_in", "POST_IS_LOCATED_IN", "Post", "Place"),
    ("comment_has_creator", "COMMENT_HAS_CREATOR", "Comment", "Person"),
    ("comment_is_located_in", "COMMENT_IS_LOCATED_IN", "Comment", "Place"),
    ("comment_has_tag", "COMMENT_HAS_TAG", "Comment", "Tag"),
    ("reply_of_post", "REPLY_OF_POST", "Comment", "Post"),
    ("reply_of_comment", "REPLY_OF_COMMENT", "Comment", "Comment"),
    ("place_is_part_of", "PLACE_IS_PART_OF", "Place", "Place"),
    ("has_type", "HAS_TYPE", "Tag", "TagClass"),
    ("is_subclass_of", "IS_SUBCLASS_OF", "TagClass", "TagClass"),
    ("organisation_is_located_in", "ORGANISATION_IS_LOCATED_IN", "Organisation", "Place"),
]

EDGE_COLLECTIONS: list[str] = [coll for coll, *_ in EDGE_DEFINITIONS]


GRAPH_NAME = "graphonauts"


def graph_edge_definitions() -> list[dict[str, list[str] | str]]:
    """Build the named-graph edge-definition list expected by ``create_graph``."""
    return [{"collection": coll, "from": [src], "to": [dst]} for coll, _key, src, dst in EDGE_DEFINITIONS]


# ---------------------------------------------------------------------------
# Secondary indices (post-load). Auto ``_key`` index handles vertex lookups.
# These cover the read-side queries.
# ---------------------------------------------------------------------------

SECONDARY_INDICES: list[tuple[str, str, list[str]]] = [
    # (collection, index_type, fields)
    ("Person", "persistent", ["creationDate"]),
    ("Person", "persistent", ["email[*]"]),
    ("Post", "persistent", ["creationDate"]),
    ("Comment", "persistent", ["creationDate"]),
    ("Forum", "persistent", ["title"]),
    ("Tag", "persistent", ["name"]),
    ("TagClass", "persistent", ["name"]),
    ("Place", "persistent", ["name"]),
    ("Organisation", "persistent", ["name"]),
]
