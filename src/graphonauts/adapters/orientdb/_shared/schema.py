"""LDBC SNB schema declarations for the OrientDB adapter.

The constants here are the single source of truth shared across the
adapter:

* The loader's upfront DDL block (``load.py::OrientDBLoader._acreate_schema``)
  -- emits ``CREATE CLASS`` for every vertex and edge name, ``CREATE PROPERTY``
  for the typed columns the bulk inserter depends on,
  ``CREATE INDEX ... UNIQUE_HASH_INDEX`` on every vertex ``id``, and the
  per-class ``ALTER CLASS ... CLUSTERSELECTION 'round-robin'`` statements
  that spread parallel inserts across the auto-created clusters.
* Verify-query generation (``verify.py``) -- iterates :data:`EDGE_DEFINITIONS`
  to build one count query per ``EXPECTED_COUNTS_SF1`` key. Because the
  canonical name is itself the OrientDB edge class name, each query is a
  plain class scan with no endpoint filter.

**Edge modelling.** One flat OrientDB edge class is declared per
``EXPECTED_COUNTS_SF1`` key. ``LIKES_POST`` and ``LIKES_COMMENT`` differ in
their endpoint pair, so each lands on its own edge class rather than a
shared ``LIKES`` class discriminated by endpoint filters; the same one
class-per-canonical shape applies across every multi-target LDBC name
(the ``IS_LOCATED_IN``, ``HAS_TAG``, ``HAS_CREATOR``, and ``REPLY_OF``
families). This keeps every verify count a plain class scan and lets the
loader write all edge classes concurrently on disjoint SBTree pages; it
also mirrors how Neo4j, ArangoDB, Memgraph, and Dgraph model these edges,
keeping the cross-DB comparison consistent. The rationale is discussed
further under :data:`EDGE_CLASSES`.

**Cluster selection.** OrientDB auto-creates one cluster per CPU core for
each class declared via ``CREATE CLASS X EXTENDS V`` (the default cluster
strategy is ``default``, which always writes to the first cluster). The
loader runs the bulk vertex insert across eight ``asyncio.gather`` tasks
that share the eight-connection ``aioorient`` query pool; without
round-robin selection all eight tasks would queue inserts onto a single
cluster and serialise on its page locks. Switching every vertex class to
``round-robin`` is a cheap, declarative lever -- inserts spread across
clusters automatically and concurrent writers stop fighting over the same
storage pages.

**Reserved-word escaping.** OrientDB SQL treats ``COMMENT`` as a keyword
(used in ``ALTER PROPERTY ... COMMENT '...'``); the ``Comment`` vertex
class therefore must be back-quoted whenever it appears in a SQL DDL or
verify statement.
"""

from typing import Final

VERTEX_CLASSES: Final[list[str]] = [
    "Person",
    "Forum",
    "Post",
    "Comment",
    "Tag",
    "TagClass",
    "Place",
    "Organisation",
]
"""LDBC SNB vertex labels, declared as ``CREATE CLASS X EXTENDS V`` upfront."""

EDGE_CLASSES: Final[list[str]] = [
    "KNOWS",
    "LIKES_POST",
    "LIKES_COMMENT",
    "HAS_INTEREST",
    "STUDY_AT",
    "WORK_AT",
    "PERSON_IS_LOCATED_IN",
    "POST_IS_LOCATED_IN",
    "COMMENT_IS_LOCATED_IN",
    "ORGANISATION_IS_LOCATED_IN",
    "HAS_MODERATOR",
    "HAS_MEMBER",
    "CONTAINER_OF",
    "FORUM_HAS_TAG",
    "POST_HAS_TAG",
    "COMMENT_HAS_TAG",
    "POST_HAS_CREATOR",
    "COMMENT_HAS_CREATOR",
    "REPLY_OF_POST",
    "REPLY_OF_COMMENT",
    "PLACE_IS_PART_OF",
    "HAS_TYPE",
    "IS_SUBCLASS_OF",
]
"""One OrientDB edge class per ``EXPECTED_COUNTS_SF1`` entry (23 total).

The earlier design consolidated multi-cardinality LDBC names onto five
shared classes (``LIKES``, ``IS_LOCATED_IN``, ``HAS_TAG``, ``HAS_CREATOR``,
``REPLY_OF``) and used ``WHERE out.@class = ... AND in.@class = ...``
filters in verify to split them apart. Two problems forced the move to
per-canonical classes:

* **Verify cost.** The endpoint filters dereference both vertex records
  for every edge in the class; for ``COMMENT_HAS_TAG``'s 2.7 M edges
  that is ~5 M random record loads. The single-purpose classes (the
  other 18) verify in milliseconds because they hit cluster metadata.
  Per-canonical classes make every verify a plain
  ``SELECT count(*) FROM <class>``.

* **Load throughput.** With shared classes, all ``HAS_TAG`` writes
  contend on one class's storage (RidBag SBTree pages) even when the
  Forum / Post / Comment endpoints are logically distinct. With
  per-canonical classes, the loader can run all edge specs concurrently
  on the eight-connection batch pool: different OrientDB classes use
  different ``out_<edge>`` / ``in_<edge>`` adjacency properties on
  shared vertices, so concurrent writes touch disjoint SBTree pages.

The flat shape also brings the OrientDB adapter in line with how Neo4j,
ArangoDB, Memgraph, and Dgraph already model these edges, which keeps
the cross-DB comparison story consistent."""

PK_INDEXES: Final[list[tuple[str, str, str]]] = [(vc, "id", "LONG") for vc in VERTEX_CLASSES]
"""``(class_name, property_name, property_type)`` triples driving the
``CREATE PROPERTY`` + ``CREATE INDEX ... UNIQUE_HASH_INDEX`` block.

Every vertex carries an ``id LONG`` primary key with a unique hash index.
The bulk loader does not actually probe these indexes -- it carries an
in-memory ``id -> RID`` map captured at INSERT time and resolves edges
client-side -- but the unique-hash index still serves the verify queries
(point lookups by ``id``) and any client adapter that does ``id``
filtering. Hash indexes are roughly 2x faster than B-tree on point
queries and don't waste storage on range support we'd never use here."""

SECONDARY_INDICES: Final[list[tuple[str, str, str, str]]] = [
    ("Person", "creationDate", "DATETIME", "NOTUNIQUE"),
    ("Person", "email", "EMBEDDEDLIST STRING", "NOTUNIQUE"),
    ("Post", "creationDate", "DATETIME", "NOTUNIQUE"),
    ("Comment", "creationDate", "DATETIME", "NOTUNIQUE"),
    ("Place", "name", "STRING", "NOTUNIQUE"),
]
"""``(class_name, property_name, property_type, index_type)`` quadruples
driving a second pass of ``CREATE PROPERTY`` + ``CREATE INDEX``.

These cover non-PK columns that catalog Cat A-E queries probe with
equality, range, or sort predicates. Hash indexes (the PK shape)
answer point lookups in O(1) but cannot serve ``BETWEEN`` / ``<`` /
``>=`` / ``ORDER BY``; the ``NOTUNIQUE`` family is OrientDB's SB-tree
variant, which supports both equality and range scans without
enforcing uniqueness on the indexed values.

The five entries serve the following catalog queries:

* ``Person.creationDate`` -- Q-S3 (indexed range scan, six-month
  window over the LDBC dataset's H1 2010 burst), Q-S5 (indexed sort
  + pagination), and the Q-M1 / Q-A2 paths that scan persons by
  birth-cohort.
* ``Person.email`` -- Q-S6 (indexed prefix lookup). The matching
  ``CREATE PROPERTY`` declares ``EMBEDDEDLIST STRING`` because a
  Person carries multiple email addresses; the OrientDB SB-tree
  index expands the embedded list and lands one entry per element,
  so ``WHERE email LIKE 'john%'`` lights the index. Previously
  declared in ``EMBEDDED_LIST_PROPERTIES`` (without the index); the
  unified spec moves the row here so the property declaration and
  the index declaration travel together.
* ``Post.creationDate`` -- Q-A4 (indexed creationDate sort over the
  Post set), Q-G1 (creationDate-bounded join filter).
* ``Comment.creationDate`` -- Q-G1 (creationDate-bounded
  comment filters in the activity-thread queries).
* ``Place.name`` -- indexed for cross-engine index-spec symmetry (no
  Cat A-E query filters on it directly).

The Post / Comment / Place entries land alongside ``Person.creationDate``
to keep OrientDB symmetric with the maximalist engines (Neo4j,
Memgraph, ArangoDB) and Dgraph's predicate-shared coverage. Without
them, the under-indexed Cat A-E queries would fall back to full
class scans on OrientDB while their counterparts on the other six
engines would hit an index path -- the cross-engine comparison
would measure scan-vs-index instead of the algorithmic difference
the catalog query is supposed to surface."""

EMBEDDED_LIST_PROPERTIES: Final[list[tuple[str, str, str]]] = [
    ("Person", "language", "EMBEDDEDLIST STRING"),
]
"""Pre-declared multi-valued ``Person`` properties.

Declared upfront rather than letting OrientDB infer the type at insert time
because the auto-inference path can mis-classify a one-element list as a
plain ``STRING`` when the first row's ``language`` only contains one entry,
which then rejects every subsequent multi-element row. Explicit
``EMBEDDEDLIST STRING`` makes the storage shape unambiguous.

``Person.email`` was previously declared here as well; the schema
unification moved it into ``SECONDARY_INDICES`` so the property
declaration and the index declaration travel together. The loader's
``SECONDARY_INDICES`` iterator emits ``CREATE PROPERTY ... IF NOT EXISTS``
ahead of ``CREATE INDEX``, so the storage-shape guarantee is preserved."""

CLUSTER_SELECTION: Final[str] = "round-robin"
"""Cluster-selection strategy applied to every vertex class via
``ALTER CLASS X CLUSTERSELECTION 'round-robin'``.

OrientDB's default strategy (``default``) sends every insert to the
class's ``defaultClusterId`` -- always the first cluster -- regardless of
how many CPU cores worth of clusters the class actually owns. Round-robin
sends each successive insert to the next cluster in the class's cluster
list, which lets the loader's eight parallel vertex tasks land in
different clusters and avoid serialising on a single cluster's page
locks. ``balanced`` is an alternative the docs mention but it adds a
per-insert size lookup; round-robin is strictly cheaper and the
distribution at SF1 is uniform enough that ``balanced`` provides no
meaningful benefit."""


DATETIME_FORMAT: Final[str] = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
"""Database-level datetime serialization format, applied once at load via
``ALTER DATABASE DATETIMEFORMAT``.

Only the HTTP/JSON transport (the ``aiohttp_rest`` client) renders a native
``DATETIME`` through this format; the binary drivers (``aioorient`` /
``pyorientdb``) decode the native wire value directly and ignore it. OrientDB's
out-of-the-box format is ``yyyy-MM-dd HH:mm:ss`` -- no timezone and only
second precision -- so a stored millisecond instant would serialise lossily
over REST (``…15:32:10.447Z`` -> ``…15:32:10``), unrecoverable client-side.
Pinning an ISO-8601 UTC format with milliseconds keeps the REST readout exact
and in the shape the cross-engine comparison layer folds onto epoch-ms. Setting
it at load (rather than per client connect) means it is configured once, at DB
provisioning, and no read path has to mutate database metadata."""

# (canonical_count_key, src_vertex_class, dst_vertex_class)
EDGE_DEFINITIONS: Final[list[tuple[str, str, str]]] = [
    ("KNOWS", "Person", "Person"),
    ("LIKES_POST", "Person", "Post"),
    ("LIKES_COMMENT", "Person", "Comment"),
    ("HAS_INTEREST", "Person", "Tag"),
    ("STUDY_AT", "Person", "Organisation"),
    ("WORK_AT", "Person", "Organisation"),
    ("PERSON_IS_LOCATED_IN", "Person", "Place"),
    ("POST_IS_LOCATED_IN", "Post", "Place"),
    ("COMMENT_IS_LOCATED_IN", "Comment", "Place"),
    ("ORGANISATION_IS_LOCATED_IN", "Organisation", "Place"),
    ("HAS_MODERATOR", "Forum", "Person"),
    ("HAS_MEMBER", "Forum", "Person"),
    ("CONTAINER_OF", "Forum", "Post"),
    ("FORUM_HAS_TAG", "Forum", "Tag"),
    ("POST_HAS_TAG", "Post", "Tag"),
    ("COMMENT_HAS_TAG", "Comment", "Tag"),
    ("POST_HAS_CREATOR", "Post", "Person"),
    ("COMMENT_HAS_CREATOR", "Comment", "Person"),
    ("REPLY_OF_POST", "Comment", "Post"),
    ("REPLY_OF_COMMENT", "Comment", "Comment"),
    ("PLACE_IS_PART_OF", "Place", "Place"),
    ("HAS_TYPE", "Tag", "TagClass"),
    ("IS_SUBCLASS_OF", "TagClass", "TagClass"),
]
"""Every ``EXPECTED_COUNTS_SF1`` edge key paired with the endpoint vertex
classes it connects.

With the flat schema, the canonical name itself is also the OrientDB edge
class name, so the previous ``edge_class`` tuple slot dropped out. The
endpoint pairs are no longer needed by verify (every count is a plain
class scan) but remain useful for query planning, schema documentation,
and any migration tool that needs to know which vertex classes a given
edge connects."""

RESERVED_CLASSES: Final[set[str]] = {"Comment"}
"""LDBC vertex/edge names colliding with OrientDB SQL reserved words.

Back-quoted whenever the name appears in a SQL statement (loader DDL, verify
queries, bulk INSERT statements).

Currently only ``Comment`` -- ``COMMENT`` is the OrientDB SQL keyword used in
``ALTER PROPERTY ... COMMENT '...''``. The other LDBC names (``Person``,
``Forum``, ``Post``, ``Tag``, ``TagClass``, ``Place``, ``Organisation``, plus
all edge names) are safe."""
