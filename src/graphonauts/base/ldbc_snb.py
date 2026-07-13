"""LDBC SNB Interactive v1 dataset schema and SF1 reference cardinalities.

This module is the database-agnostic source of truth for the LDBC SNB
Interactive v1 workload that all adapters load and verify against. It enumerates
the vertex labels and edge relationship types of the published schema, plus the
expected SF1 cardinalities used by ``graphonauts verify <db>``.

**Source.** The LDBC SNB Interactive v1 schema is documented at
``https://ldbcouncil.org/benchmarks/snb/`` and in the LDBC SNB Interactive v1
specification PDF. The reference clones (``ldbc-snb/ldbc_snb_docs/`` and
``ldbc-snb/ldbc_snb_interactive_v1_impls/``) are not present on disk for this
project; the user downloads SF1 archives directly from the website.

**Every adapter loads a ``StringDateFormatter`` archive (ISO-8601 dates).**
Each still declares its own ``CSV_VARIANT`` in its package ``__init__.py``, but
the date-format axis is now uniform: ISO strings are what every engine's native
datetime parser consumes directly, they carry the UTC offset explicitly, and
``birthday`` arrives as a real calendar date. So each loader is a clean
"parse ISO -> the engine's native temporal type" with no epoch construction and
no surrogate storage. The one representational difference that reconciliation
handles lives in the comparison layer (:mod:`graphonauts.base.compare`), which
folds native temporals, ISO strings, and epoch-ms integers alike onto canonical
epoch-milliseconds UTC. Temporal semantics come from :data:`TEMPORAL_COLUMNS`.

The only archive axis that still varies is the foreign-key / multi-value
*layout*, chosen by data model rather than by dates:

- ``CsvMergeForeign-StringDateFormatter`` -- Postgres and Dgraph. Multi-valued
  ``email`` / ``language`` ship as separate junction CSVs, matching relational
  junction tables and Dgraph's repeated-predicate triples.
- ``CsvCompositeMergeForeign-StringDateFormatter`` -- Neo4j, Memgraph, ArangoDB,
  OrientDB, NebulaGraph (and Gremlin). ``email`` / ``language`` are merged inline
  as semicolon-joined columns, matching property-graph list properties, document
  arrays, and OrientDB ``EMBEDDEDLIST``.

Per-DB rationale lives in ``docs/loading/<db>.md``; the cross-cutting
temporal design is in ``docs/temporal.md``. Both archives are downloaded
by the user from ldbcouncil.org and extracted under ``data/raw/sf1/<variant>/``.

**Subtype handling.** Two LDBC vertex labels are unions:
- ``Place`` = ``Country | City | Continent`` (column ``type`` discriminates)
- ``Organisation`` = ``University | Company`` (column ``type`` discriminates)

Verify queries count at the parent level by default. Per-subtype counts can be
added later if the OLTP workload requires it.

**SF1 cardinalities.** Populate from your downloaded archive. The verify command
treats absent counts as a non-fatal "no expected count configured" status; first
run prints actuals, then those values are pasted into ``EXPECTED_COUNTS_SF1``
to lock the verify gate.
"""

from typing import Final

# ---------------------------------------------------------------------------
# Schema -- vertex labels and edge relationship types
# ---------------------------------------------------------------------------

VERTEX_LABELS: Final[list[str]] = [
    "Person",
    "Forum",
    "Post",
    "Comment",
    "Tag",
    "TagClass",
    "Place",
    "Organisation",
]

# Edge relationship types. The "_<endpoint>" suffix appears where a single LDBC
# relationship name spans multiple endpoint pairs and we need to count them
# separately (e.g. LIKES_POST vs LIKES_COMMENT, REPLY_OF_POST vs REPLY_OF_COMMENT).
EDGE_TYPES: Final[list[str]] = [
    "KNOWS",
    "LIKES_POST",
    "LIKES_COMMENT",
    "HAS_INTEREST",
    "STUDY_AT",
    "WORK_AT",
    "PERSON_IS_LOCATED_IN",
    "HAS_MODERATOR",
    "HAS_MEMBER",
    "CONTAINER_OF",
    "FORUM_HAS_TAG",
    "POST_HAS_TAG",
    "POST_HAS_CREATOR",
    "POST_IS_LOCATED_IN",
    "COMMENT_HAS_CREATOR",
    "COMMENT_IS_LOCATED_IN",
    "COMMENT_HAS_TAG",
    "REPLY_OF_POST",
    "REPLY_OF_COMMENT",
    "PLACE_IS_PART_OF",
    "HAS_TYPE",
    "IS_SUBCLASS_OF",
    "ORGANISATION_IS_LOCATED_IN",
]

# Multi-valued person properties live in separate CSV files in LDBC's CSV format.
# Counts are per-row (one row per (person, value) pair). Tracked alongside edges
# in verify because their cardinality is workload-relevant.
PERSON_MULTIVALUED: Final[list[str]] = [
    "Person_email",
    "Person_speaks",
]

# ---------------------------------------------------------------------------
# Temporal column semantics -- the database-agnostic source of truth
# ---------------------------------------------------------------------------
#
# Which LDBC columns carry a date/time, and at what granularity. Every adapter
# now loads from a ``StringDateFormatter`` archive (ISO-8601 input), so a loader
# only needs to know *which* columns to parse into its engine's native temporal
# type and whether each is a calendar date or a millisecond instant. That
# knowledge used to be hard-coded and re-derived inside every ``load.py``;
# consolidating it here keeps the eight loaders honest about the same contract.
#
# All instants are UTC. ``birthday`` is a calendar ``DATE`` with no time
# component (the archive ships it as ``1989-12-03``); ``creationDate`` (on
# Person / Forum / Post / Comment and on the KNOWS / LIKES_POST / LIKES_COMMENT
# edges) and ``joinDate`` (on HAS_MEMBER) are ``DATETIME`` values with
# millisecond precision (``2010-02-14T15:32:10.447+0000``).
#
# ``classYear`` and ``workFrom`` look date-ish but are plain integer years in the
# archive (``2011``, ``2013``); they are listed as an explicit *exclusion* so a
# future loader edit does not accidentally wrap them in a datetime constructor.

TEMPORAL_COLUMNS: Final[dict[str, str]] = {
    "birthday": "DATE",
    "creationDate": "DATETIME",
    "joinDate": "DATETIME",
}
"""Temporal column name -> semantic kind (``"DATE"`` or ``"DATETIME"``), UTC."""

NON_TEMPORAL_YEAR_COLUMNS: Final[list[str]] = ["classYear", "workFrom"]
"""Integer-year columns that are deliberately *not* temporals."""

# ---------------------------------------------------------------------------
# Expected SF1 cardinalities (locked by first verify against the SF1 archive)
# ---------------------------------------------------------------------------
#
# Source: ``graphonauts verify postgres`` and ``graphonauts verify neo4j``
# both produced these exact counts on the LDBC SNB Interactive v1 SF1
# archives downloaded from ldbcouncil.org (verified 2026-05-07). The two
# adapters agreed on every shared entity, which is itself the first
# cross-DB consistency check the framework provides.
#
# Verify behaviour: any entity not present in this dict is treated as "no
# expected count configured" -- the actual count is printed but not asserted.
# Add entries here for any new entity that lands in an adapter's
# VERIFY_QUERIES list.
#
# Sanity invariants (good to remember when debugging):
#   * REPLY_OF_POST + REPLY_OF_COMMENT == Comment total (every comment
#     replies to exactly one parent message).
#   * PERSON_IS_LOCATED_IN == Person total (every person has a city).
#   * HAS_MODERATOR == Forum total (every forum has a moderator).
#   * CONTAINER_OF == POST_HAS_CREATOR == POST_IS_LOCATED_IN == Post total.
#   * COMMENT_HAS_CREATOR == COMMENT_IS_LOCATED_IN == Comment total.
#   * ORGANISATION_IS_LOCATED_IN == Organisation total.
#   * HAS_TYPE == Tag total (every tag has a type).
#
# Person_email / Person_speaks are only meaningful for Postgres
# (CsvMergeForeign variant ships separate junction files); in Neo4j's
# CompositeMergeForeign variant these are merged into person_0_0.csv as
# semicolon-separated lists and stored as Cypher list properties on
# Person nodes.
EXPECTED_COUNTS_SF1: Final[dict[str, int]] = {
    # --- Vertex counts ---
    "Person": 9_892,
    "Forum": 90_492,
    "Post": 1_003_605,
    "Comment": 2_052_169,
    "Tag": 16_080,
    "TagClass": 71,
    "Place": 1_460,
    "Organisation": 7_955,
    # --- Multi-valued person properties (Postgres only) ---
    "Person_email": 20_975,
    "Person_speaks": 21_784,
    # --- Edge counts (M-N or with edge properties) ---
    "KNOWS": 180_623,
    "LIKES_POST": 751_677,
    "LIKES_COMMENT": 1_438_418,
    "HAS_INTEREST": 229_166,
    "STUDY_AT": 7_949,
    "WORK_AT": 21_654,
    "HAS_MEMBER": 1_611_869,
    "FORUM_HAS_TAG": 309_766,
    "POST_HAS_TAG": 713_258,
    "COMMENT_HAS_TAG": 2_698_393,
    # --- Edge counts (1-N FK columns on vertex tables) ---
    "PERSON_IS_LOCATED_IN": 9_892,
    "HAS_MODERATOR": 90_492,
    "CONTAINER_OF": 1_003_605,
    "POST_HAS_CREATOR": 1_003_605,
    "POST_IS_LOCATED_IN": 1_003_605,
    "COMMENT_HAS_CREATOR": 2_052_169,
    "COMMENT_IS_LOCATED_IN": 2_052_169,
    "REPLY_OF_POST": 1_011_420,
    "REPLY_OF_COMMENT": 1_040_749,
    "PLACE_IS_PART_OF": 1_454,
    "HAS_TYPE": 16_080,
    "IS_SUBCLASS_OF": 70,
    "ORGANISATION_IS_LOCATED_IN": 7_955,
}
