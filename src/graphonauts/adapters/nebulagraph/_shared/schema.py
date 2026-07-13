"""nGQL DDL for the LDBC SNB Interactive v1 schema in NebulaGraph.

The DDL is split into three groups that the loader applies at different points
in the load lifecycle:

1. ``SPACE_DDL`` and ``TAG_DDL`` / ``EDGE_DDL`` run inside the importer's
   ``manager.hooks.before`` block, immediately followed by a ``wait: 20s`` to
   absorb NebulaGraph's heartbeat-driven schema propagation between graphd
   and the storaged tier. Skipping that wait routinely yields
   ``SemanticError: Space does not exist`` on the first ingest INSERT.

2. ``INDEX_DDL`` (the names + CREATE statements) runs from the loader on the
   nebula3-python client after the importer exits (see the index strategy in
   docs/loading/nebulagraph.md: indices are created exactly once, after data
   ingest). Building indexes on populated tags is faster than maintaining them
   incrementally during ingest, and skipping ``IGNORE_EXISTED_INDEX`` lets the
   importer take its non-index-updating fast path.

3. ``REBUILD_DDL`` runs immediately after the index DDL: NebulaGraph index
   creation only registers the index in metad; data backfill is a separate
   asynchronous job triggered by ``REBUILD TAG INDEX`` / ``REBUILD EDGE
   INDEX``. The loader polls ``SHOW JOB <id>`` until each rebuild reports
   ``FINISHED``.

NebulaGraph property quirks worth knowing while reading this file:

- VIDs live in a single namespace across every tag in a space. The LDBC
  integer IDs are not globally unique across entity types, so the loader
  prefixes them per entity (``person_<id>``, ``comment_<id>``, …) via the
  importer's ``concatItems``. The VID prefix is also what verify-side
  queries would need if they ever looked up by VID -- here we use
  ``SHOW STATS`` so the prefix only surfaces during load.

- Temporal columns are stored as native ``DATETIME`` (``creationDate`` /
  ``joinDate``) and ``DATE`` (``birthday``), matching the other engines with a
  real temporal type. NebulaGraph's ``DATETIME`` is timezone-naive and rejects
  an offset suffix, so the loader stages offset-stripped copies of the
  temporal-bearing CSVs (``2010-02-14T15:32:10.447+0000`` -> ``...447``) before
  the importer runs -- ``nebula-importer`` has no per-value transform of its own.
  All containers run ``TZ=UTC`` so the naive datetime is unambiguous, and the
  comparison layer folds the returned value onto the same epoch-ms every other
  engine produces.

- Person's ``email`` and ``language`` columns arrive as semicolon-joined
  lists inside ``CsvCompositeMergeForeign``'s person CSV (e.g.
  ``alice@example.com;alice2@example.com``). NebulaGraph 3.x has a LIST
  type but it cannot be used as a vertex property (only inside expressions
  and result rows), so we store the joined string verbatim. Queries needing
  per-value semantics can ``SPLIT`` server-side.

- ``type`` is a reserved word in nGQL; Place's and Organisation's subtype
  discriminator columns are renamed to ``placeType`` / ``organisationType``
  to avoid quoting every reference with backticks. Other adapters in this
  project make the equivalent rename (Dgraph uses ``type_label``).
"""

from typing import Final

from graphonauts.adapters.nebulagraph import (
    PARTITION_NUM,
    REPLICA_FACTOR,
    SPACE_NAME,
    VID_FIXED_STRING_BYTES,
)

# ---------------------------------------------------------------------------
# VID prefixing: each entity type carries its own namespace inside the
# unified VID space. The importer's ``concatItems: ["<prefix>", <col_index>]``
# uses these values to build VIDs from LDBC integer IDs without collision.
# ---------------------------------------------------------------------------

VID_PREFIX: Final[dict[str, str]] = {
    "Person": "person_",
    "Forum": "forum_",
    "Post": "post_",
    "Comment": "comment_",
    "Tag": "tag_",
    "TagClass": "tagclass_",
    "Place": "place_",
    "Organisation": "org_",
}


# ---------------------------------------------------------------------------
# Space DDL (single statement; the importer's hooks.before runs it once)
# ---------------------------------------------------------------------------

SPACE_DDL: Final[str] = (
    f"CREATE SPACE IF NOT EXISTS {SPACE_NAME} ("
    f"partition_num={PARTITION_NUM}, "
    f"replica_factor={REPLICA_FACTOR}, "
    f"vid_type=FIXED_STRING({VID_FIXED_STRING_BYTES})"
    f")"
)

USE_SPACE_DDL: Final[str] = f"USE {SPACE_NAME}"


# ---------------------------------------------------------------------------
# Tag DDL -- one CREATE TAG per LDBC vertex label.
# Property order here is the ordering the importer YAML will reference by
# index, so changing it requires the matching update in importer_config.py.
# ---------------------------------------------------------------------------

TAG_DDL: Final[dict[str, str]] = {
    "Person": (
        "CREATE TAG IF NOT EXISTS Person ("
        "firstName STRING NOT NULL, "
        "lastName STRING NOT NULL, "
        "gender STRING NOT NULL, "
        "birthday DATE NOT NULL, "
        "creationDate DATETIME NOT NULL, "
        "locationIP STRING NOT NULL, "
        "browserUsed STRING NOT NULL, "
        "email STRING NULL, "
        "speaks STRING NULL"
        ")"
    ),
    "Forum": ("CREATE TAG IF NOT EXISTS Forum (title STRING NOT NULL, creationDate DATETIME NOT NULL)"),
    "Post": (
        "CREATE TAG IF NOT EXISTS Post ("
        "imageFile STRING NULL, "
        "creationDate DATETIME NOT NULL, "
        "locationIP STRING NOT NULL, "
        "browserUsed STRING NOT NULL, "
        "postLanguage STRING NULL, "
        "content STRING NULL, "
        "length INT64 NOT NULL"
        ")"
    ),
    # Two LDBC names clash with nGQL keywords: ``Tag`` is a reserved keyword
    # (``TAG``) and rejects without backticks; ``Comment`` is non-reserved but
    # has uppercase letters, which makes nGQL auto-lowercase the identifier
    # to ``comment`` unless backticks preserve the case. nebula-importer's
    # generated INSERT / UPDATE / DELETE statements run every tag and edge
    # name through ``utils.ConvertIdentifier`` (release-4.1/pkg/utils/string.go),
    # which unconditionally wraps the name in backticks, so matching that
    # convention here keeps the catalog name case-preserved on both sides.
    "Comment": (
        "CREATE TAG IF NOT EXISTS `Comment` ("
        "creationDate DATETIME NOT NULL, "
        "locationIP STRING NOT NULL, "
        "browserUsed STRING NOT NULL, "
        "content STRING NULL, "
        "length INT64 NOT NULL"
        ")"
    ),
    "Tag": "CREATE TAG IF NOT EXISTS `Tag` (name STRING NOT NULL, url STRING NOT NULL)",
    "TagClass": "CREATE TAG IF NOT EXISTS TagClass (name STRING NOT NULL, url STRING NOT NULL)",
    "Place": ("CREATE TAG IF NOT EXISTS Place (name STRING NOT NULL, url STRING NOT NULL, placeType STRING NOT NULL)"),
    "Organisation": (
        "CREATE TAG IF NOT EXISTS Organisation ("
        "name STRING NOT NULL, "
        "url STRING NOT NULL, "
        "organisationType STRING NOT NULL"
        ")"
    ),
}


# ---------------------------------------------------------------------------
# Edge DDL -- one CREATE EDGE per LDBC relationship type. Edges with no
# property columns are declared empty (NebulaGraph allows property-less
# edges); edges with timestamps (KNOWS / LIKES_* / HAS_MEMBER) store them
# as native DATETIME. Only the integer year columns (STUDY_AT.classYear,
# WORK_AT.workFrom) are stored as INT64.
# ---------------------------------------------------------------------------

EDGE_DDL: Final[dict[str, str]] = {
    "KNOWS": "CREATE EDGE IF NOT EXISTS KNOWS (creationDate DATETIME NOT NULL)",
    "LIKES_POST": "CREATE EDGE IF NOT EXISTS LIKES_POST (creationDate DATETIME NOT NULL)",
    "LIKES_COMMENT": "CREATE EDGE IF NOT EXISTS LIKES_COMMENT (creationDate DATETIME NOT NULL)",
    "HAS_INTEREST": "CREATE EDGE IF NOT EXISTS HAS_INTEREST ()",
    "STUDY_AT": "CREATE EDGE IF NOT EXISTS STUDY_AT (classYear INT64 NOT NULL)",
    "WORK_AT": "CREATE EDGE IF NOT EXISTS WORK_AT (workFrom INT64 NOT NULL)",
    "HAS_MEMBER": "CREATE EDGE IF NOT EXISTS HAS_MEMBER (joinDate DATETIME NOT NULL)",
    "FORUM_HAS_TAG": "CREATE EDGE IF NOT EXISTS FORUM_HAS_TAG ()",
    "POST_HAS_TAG": "CREATE EDGE IF NOT EXISTS POST_HAS_TAG ()",
    "COMMENT_HAS_TAG": "CREATE EDGE IF NOT EXISTS COMMENT_HAS_TAG ()",
    "PERSON_IS_LOCATED_IN": "CREATE EDGE IF NOT EXISTS PERSON_IS_LOCATED_IN ()",
    "HAS_MODERATOR": "CREATE EDGE IF NOT EXISTS HAS_MODERATOR ()",
    "CONTAINER_OF": "CREATE EDGE IF NOT EXISTS CONTAINER_OF ()",
    "POST_HAS_CREATOR": "CREATE EDGE IF NOT EXISTS POST_HAS_CREATOR ()",
    "POST_IS_LOCATED_IN": "CREATE EDGE IF NOT EXISTS POST_IS_LOCATED_IN ()",
    "COMMENT_HAS_CREATOR": "CREATE EDGE IF NOT EXISTS COMMENT_HAS_CREATOR ()",
    "COMMENT_IS_LOCATED_IN": "CREATE EDGE IF NOT EXISTS COMMENT_IS_LOCATED_IN ()",
    "REPLY_OF_POST": "CREATE EDGE IF NOT EXISTS REPLY_OF_POST ()",
    "REPLY_OF_COMMENT": "CREATE EDGE IF NOT EXISTS REPLY_OF_COMMENT ()",
    "PLACE_IS_PART_OF": "CREATE EDGE IF NOT EXISTS PLACE_IS_PART_OF ()",
    "HAS_TYPE": "CREATE EDGE IF NOT EXISTS HAS_TYPE ()",
    "IS_SUBCLASS_OF": "CREATE EDGE IF NOT EXISTS IS_SUBCLASS_OF ()",
    "ORGANISATION_IS_LOCATED_IN": "CREATE EDGE IF NOT EXISTS ORGANISATION_IS_LOCATED_IN ()",
}


# ---------------------------------------------------------------------------
# Indexes -- created post-load (see the index strategy in
# docs/loading/nebulagraph.md). Only the properties the indexed-vs-non-indexed
# comparisons need get indexes; everything else stays unindexed so the paired
# non-indexed queries execute the way the schema intends.
#
# Person.id is the VID itself in this schema; FETCH PROP ON Person <vid> is
# the natural point-lookup operation and needs no separate index. STRING
# property indexes require an explicit prefix length (NebulaGraph rejects
# uncapped string indexes); 128 bytes is large enough to cover
# semicolon-joined LDBC emails without truncation.
#
# Names follow the convention ``<tag_or_edge>_<property>_idx`` so the
# REBUILD JOB output is greppable per entity.
# ---------------------------------------------------------------------------

TAG_INDEX_DDL: Final[dict[str, str]] = {
    "person_email_idx": "CREATE TAG INDEX IF NOT EXISTS person_email_idx ON Person(email(128))",
    "person_creationdate_idx": "CREATE TAG INDEX IF NOT EXISTS person_creationdate_idx ON Person(creationDate)",
    # Cat A-E catalog symmetry with the maximalist engines (Neo4j /
    # Memgraph / ArangoDB) and Dgraph's predicate-shared coverage:
    # Q-A4 / Q-G1 sort and filter on Post.creationDate, Q-G1 on
    # Comment.creationDate; Place.name is indexed for cross-engine
    # index-spec symmetry. Without these, NebulaGraph's distributed engine refuses
    # ``LOOKUP ON Post`` / ``LOOKUP ON Place`` for lack of an indexed
    # predicate, forcing the catalog query to either error or scan via
    # an unrelated index -- neither lands the access path the
    # cross-engine comparison is supposed to measure. ``Comment`` is
    # back-quoted because nGQL auto-lowercases unquoted mixed-case
    # identifiers; ``Place(name(64))`` caps the prefix at 64 bytes,
    # which fits every country / city / continent name at SF1 with
    # room to spare.
    "post_creationdate_idx": "CREATE TAG INDEX IF NOT EXISTS post_creationdate_idx ON Post(creationDate)",
    "comment_creationdate_idx": "CREATE TAG INDEX IF NOT EXISTS comment_creationdate_idx ON `Comment`(creationDate)",
    "place_name_idx": "CREATE TAG INDEX IF NOT EXISTS place_name_idx ON Place(name(64))",
}

EDGE_INDEX_DDL: Final[dict[str, str]] = {
    # No query targets an indexed edge property; the block is kept as a
    # hook point so adding one is a single dict entry plus a REBUILD
    # invocation.
}

ALL_INDEX_DDL: Final[dict[str, str]] = {**TAG_INDEX_DDL, **EDGE_INDEX_DDL}


def rebuild_tag_index_stmt(name: str) -> str:
    return f"REBUILD TAG INDEX {name}"


def rebuild_edge_index_stmt(name: str) -> str:
    return f"REBUILD EDGE INDEX {name}"


# ---------------------------------------------------------------------------
# Hooks-before wait (for the importer YAML's manager.hooks.before). After the
# importer applies the schema DDL it waits for heartbeat propagation before
# issuing the first INSERT. The actual statement groups are assembled in
# importer_config.py (``_HOOKS_BEFORE``).
# ---------------------------------------------------------------------------

HOOKS_BEFORE_WAIT_SECONDS: Final[int] = 20
"""Heartbeat-propagation grace period. NebulaGraph's CREATE SPACE / CREATE TAG /
CREATE EDGE return immediately but the schema is not fully usable across
graphd / storaged until the next heartbeat tick, ~10-15 s by default
(``heartbeat_interval_secs`` config knob, 10 s upstream default). 20 s is a
safe upper bound that still keeps the loader's wall-clock tight."""
