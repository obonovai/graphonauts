"""Dgraph DQL schema for the LDBC SNB Interactive v1 dataset.

Dgraph models everything as predicates on nodes; there are no first-class
edge objects. A "Person knows Alice" fact becomes a uid-list predicate
(``knows: [uid]``) on the Person node pointing at the Alice node, plus a
``<dgraph.type>`` predicate on each node carrying its LDBC label.

**Predicates are global, not per-type.** Two LDBC fields named identically
in the source schema collide unless we rename one. Specifically:

- ``Person.language`` (multi-valued list of spoken languages, read from the
  ``CsvMergeForeign-StringDateFormatter`` archive's separate
  ``person_speaks_language_0_0.csv`` junction file, one row per language)
  is published as ``speaks: [string]``.
- ``Person.email`` (multi-valued, from the sibling
  ``person_email_emailaddress_0_0.csv`` junction file) is published as
  ``email: [string]``.
- ``Post.language`` (single-valued, the post's content language) is
  published as ``post_language: string``.

The verify table counts these via ``Person_speaks`` (sum of ``count(speaks)``
across Person) and ``Person_email`` (same shape on ``email``).

**Indices.** Each predicate that participates in a query filter or sort
gets an index. The load + verify hot path is ``func: type(X)`` for type
counts and ``has(<predicate>)`` for edge counts; both work without
per-predicate indices. The persistent indices declared below cover the
read-side queries (string lookups, datetime range scans). Edge predicates
are declared ``[uid] @reverse`` so reverse-direction queries (``~knows``)
work without rebuilding.

**Edge properties (creationDate on KNOWS / LIKES_*, joinDate on HAS_MEMBER,
classYear on STUDY_AT, workFrom on WORK_AT)** are carried as Dgraph *facets*
on the uid predicate -- the loader appends an RDF facet clause
(``_:a <knows> _:b (creationDate=…) .``) so the property travels with the
edge without reifying it into a node. Facets are schemaless (no ``schema.txt``
entry) and are auto-typed by value: bare RFC-3339 datetimes become DATETIME
facets, bare integers become INT facets (``types/facets/utils.go``). This keeps
Dgraph's edge cardinalities identical to every other engine while preserving
the six attributed edges' scalar payloads. Note: facets are not indexable, but
no other engine indexes these edge properties either, so parity holds. See
``adapters/dgraph/load.py::_facet_datetime`` / ``_facet_int``.

Indices are load-time, baked into the schema and applied by ``dgraph bulk
-s schema.txt``. No per-query setup/teardown. See
docs/loading/dgraph.md (Index strategy).
"""

from typing import Final

# ---------------------------------------------------------------------------
# Vertex (type) labels -- match LDBC SNB Interactive v1
# ---------------------------------------------------------------------------

VERTEX_TYPES: Final[list[str]] = [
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
# Edge predicates: (predicate, canonical_key matching EXPECTED_COUNTS_SF1,
#                   src vertex type, dst vertex type)
# ---------------------------------------------------------------------------

EDGE_PREDICATES: Final[list[tuple[str, str, str, str]]] = [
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

EDGE_PREDICATE_NAMES: Final[list[str]] = [pred for pred, *_ in EDGE_PREDICATES]


# ---------------------------------------------------------------------------
# DQL schema (passed to ``dgraph bulk -s schema.txt``).
#
# Layout:
#   1. Scalar predicates (Person/Forum/Post/Comment/Tag/etc. property fields)
#   2. Multi-valued scalar predicates (Person.email, Person.speaks)
#   3. Edge predicates (one per LDBC relationship type, ``[uid] @reverse``)
#   4. Type definitions (LDBC labels) declaring which predicates each holds
# ---------------------------------------------------------------------------

DQL_SCHEMA: Final[str] = """\
# --- LDBC integer ID kept as a scalar predicate. We use the blank-node
# subject (``_:Person_<id>``) to encode identity in the bulk loader's input;
# this ``ldbc_id`` carries the original numeric ID for downstream queries.
ldbc_id: int @index(int) .

# --- String predicates (single-valued) ---
#
# Person.firstName / Person.lastName are deliberately non-indexed (see
# docs/loading/dgraph.md, "Deliberately non-indexed") -- they serve as the
# scan-path columns for Q-S2 (non-indexed point lookup) and Q-M2 (sort
# without index). Same
# rationale on the other six DBs: none of postgres / neo4j / memgraph /
# arangodb / orientdb / nebulagraph indexes these properties.
#
# ``name`` carries ``@index(exact)`` for cross-engine index-spec symmetry.
# Three of the six other engines (Neo4j, Memgraph, ArangoDB) speculatively
# index Place / Tag / Forum names as part of their broader maximalist index
# spec; the remaining three (Postgres, OrientDB, NebulaGraph) index
# Place.name only -- matching the Cat A-E coverage Dgraph achieves here via
# the global predicate. ``Tag.name`` / ``TagClass.name`` / ``Forum.title``
# remain unindexed because no Cat A-E query filters on them.
name: string @index(exact) .
firstName: string .
lastName: string .
title: string .
gender: string .
url: string .
imageFile: string .
content: string .
type_label: string @index(exact) .
locationIP: string .
browserUsed: string .
post_language: string .

# --- Multi-valued strings (Person email + spoken languages) ---
email: [string] @index(exact) .
speaks: [string] @index(exact) .

# --- Numeric predicates ---
length: int .

# --- Datetime predicates (RFC 3339; LDBC StringDateFormatter ISO8601 strings
# normalise into this on the way in) ---
creationDate: datetime @index(year) .
birthday: datetime @index(year) .

# --- Edge predicates (all uid lists with @reverse so backward traversal
# (~knows, ~has_member) is available without a second pass) ---
knows: [uid] @reverse .
likes_post: [uid] @reverse .
likes_comment: [uid] @reverse .
has_interest: [uid] @reverse .
study_at: [uid] @reverse .
work_at: [uid] @reverse .
person_is_located_in: [uid] @reverse .
has_moderator: [uid] @reverse .
has_member: [uid] @reverse .
container_of: [uid] @reverse .
forum_has_tag: [uid] @reverse .
post_has_tag: [uid] @reverse .
post_has_creator: [uid] @reverse .
post_is_located_in: [uid] @reverse .
comment_has_creator: [uid] @reverse .
comment_is_located_in: [uid] @reverse .
comment_has_tag: [uid] @reverse .
reply_of_post: [uid] @reverse .
reply_of_comment: [uid] @reverse .
place_is_part_of: [uid] @reverse .
has_type: [uid] @reverse .
is_subclass_of: [uid] @reverse .
organisation_is_located_in: [uid] @reverse .

# --- Type definitions (LDBC labels). ``type(Person)`` etc. resolve to the
# matching ``<dgraph.type>`` predicate emitted on every node. ---
type Person {
  ldbc_id
  firstName
  lastName
  gender
  birthday
  creationDate
  locationIP
  browserUsed
  email
  speaks
  knows
  likes_post
  likes_comment
  has_interest
  study_at
  work_at
  person_is_located_in
}

type Forum {
  ldbc_id
  title
  creationDate
  has_moderator
  has_member
  container_of
  forum_has_tag
}

type Post {
  ldbc_id
  imageFile
  creationDate
  locationIP
  browserUsed
  post_language
  content
  length
  post_has_creator
  post_is_located_in
  post_has_tag
}

type Comment {
  ldbc_id
  creationDate
  locationIP
  browserUsed
  content
  length
  comment_has_creator
  comment_is_located_in
  comment_has_tag
  reply_of_post
  reply_of_comment
}

type Tag {
  ldbc_id
  name
  url
  has_type
}

type TagClass {
  ldbc_id
  name
  url
  is_subclass_of
}

type Place {
  ldbc_id
  name
  url
  type_label
  place_is_part_of
}

type Organisation {
  ldbc_id
  name
  url
  type_label
  organisation_is_located_in
}
"""
