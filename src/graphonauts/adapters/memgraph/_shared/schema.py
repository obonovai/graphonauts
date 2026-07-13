"""Memgraph schema indices for LDBC SNB Interactive v1.

Indices are a load-time concern (see docs/loading/memgraph.md). Two important
Memgraph deltas vs Neo4j 5.x informed the chosen DDL:

- **No ``UNIQUE`` constraints used.** In Neo4j 5.x, a uniqueness constraint
  implicitly creates a B-tree index that ``MATCH (n:Label {prop: x})``
  lookups can use. In Memgraph the constraint enforces uniqueness but does
  **not** automatically create a label-property index for fast lookup; it
  also adds non-trivial check overhead on every insert. Empirically (2026-05-07
  attempt with constraints), the load hung indefinitely after 5 000 rows of
  HAS_TYPE -- diagnosed as a combination of full-label scans during edge
  ingest plus constraint-maintenance churn. The old project's Memgraph
  adapter never used constraints; we follow that pattern.

- **Explicit ``CREATE INDEX ON :Label(prop)``** is required for fast MATCH
  lookups. The pre-load index set covers every vertex's primary-key column
  so the edge-ingest ``MATCH`` is a single-key probe.

LDBC SNB SF1 IDs are known to be globally unique, so omitting uniqueness
enforcement at the storage layer is safe -- verify-step row counts catch any
accidental duplication.
"""

# Pre-load: explicit label-property indices on each vertex's primary key.
# Required so edge-ingest MATCH (n:Label {id: x}) lookups are O(1) probes,
# not O(N) label scans.
PRE_LOAD_INDICES: list[str] = [
    "CREATE INDEX ON :Person(id)",
    "CREATE INDEX ON :Forum(id)",
    "CREATE INDEX ON :Post(id)",
    "CREATE INDEX ON :Comment(id)",
    "CREATE INDEX ON :Tag(id)",
    "CREATE INDEX ON :TagClass(id)",
    "CREATE INDEX ON :Place(id)",
    "CREATE INDEX ON :Organisation(id)",
]

# Secondary indices created after data ingest. Cover the read-side queries
# (Q-S3 indexed range, Q-S6 prefix search, Q-M1 sort with index).
POST_LOAD_INDICES: list[str] = [
    "CREATE INDEX ON :Person(creationDate)",
    "CREATE INDEX ON :Person(email)",
    "CREATE INDEX ON :Post(creationDate)",
    "CREATE INDEX ON :Comment(creationDate)",
    "CREATE INDEX ON :Forum(title)",
    "CREATE INDEX ON :Tag(name)",
    "CREATE INDEX ON :TagClass(name)",
    "CREATE INDEX ON :Place(name)",
    "CREATE INDEX ON :Organisation(name)",
]

# Wipe-everything statement used for idempotent re-runs. Memgraph supports
# DETACH DELETE but not the ``CALL { ... } IN TRANSACTIONS`` chunking form
# Neo4j uses; for SF1 a single DETACH DELETE is fine.
CLEAR_STATEMENT = "MATCH (n) DETACH DELETE n"
