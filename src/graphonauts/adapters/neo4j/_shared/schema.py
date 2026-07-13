"""Neo4j schema constraints and indices for LDBC SNB Interactive v1.

Indices are part of the loaded dataset, not the per-query benchmark. The full
set is created **once** during load.

**Order exception.** Cypher ``LOAD CSV`` followed by ``MATCH`` on a vertex
property (used to wire up edges from merged FK columns) needs an index on that
property *before* edge ingest, or the lookup is O(n) per row. The ``UNIQUE``
constraints on every vertex's ``id`` therefore run **before** the data load,
not after. Non-unique secondary indices (Q-S6 prefix search, Q-M1 sort with
index, etc.) still run post-load. See ``docs/loading/neo4j.md`` for the
rationale.

**Indexed-vs-non-indexed comparison.** ``Person.id``, ``Person.email``,
``Person.creationDate`` are indexed; ``Person.firstName``, ``lastName``,
``locationIP``, ``browserUsed`` are deliberately not indexed so Q-S1/Q-S2 and
Q-S3/Q-S4 can target the same label without modifying the index environment.
"""

# Unique constraints on every vertex's id. Each implicitly creates an index
# that the loader's MATCH lookups depend on during edge creation.
PRE_LOAD_CONSTRAINTS: list[str] = [
    "CREATE CONSTRAINT person_id IF NOT EXISTS FOR (n:Person) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT forum_id IF NOT EXISTS FOR (n:Forum) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT post_id IF NOT EXISTS FOR (n:Post) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT comment_id IF NOT EXISTS FOR (n:Comment) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT tag_id IF NOT EXISTS FOR (n:Tag) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT tagclass_id IF NOT EXISTS FOR (n:TagClass) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT place_id IF NOT EXISTS FOR (n:Place) REQUIRE n.id IS UNIQUE",
    "CREATE CONSTRAINT organisation_id IF NOT EXISTS FOR (n:Organisation) REQUIRE n.id IS UNIQUE",
]

# Secondary indices created after data ingest. These cover the queries that
# need index access on non-PK properties.
POST_LOAD_INDICES: list[str] = [
    # Person -- indexed-access targets for Q-S3, Q-S6, Q-M1
    "CREATE INDEX person_creation_date IF NOT EXISTS FOR (n:Person) ON (n.creationDate)",
    "CREATE INDEX person_email IF NOT EXISTS FOR (n:Person) ON (n.email)",
    # Post / Comment -- creationDate is the natural sort key for many queries
    "CREATE INDEX post_creation_date IF NOT EXISTS FOR (n:Post) ON (n.creationDate)",
    "CREATE INDEX comment_creation_date IF NOT EXISTS FOR (n:Comment) ON (n.creationDate)",
    # Forum.title and Tag.name appear in pattern queries
    "CREATE INDEX forum_title IF NOT EXISTS FOR (n:Forum) ON (n.title)",
    "CREATE INDEX tag_name IF NOT EXISTS FOR (n:Tag) ON (n.name)",
    "CREATE INDEX tagclass_name IF NOT EXISTS FOR (n:TagClass) ON (n.name)",
    "CREATE INDEX place_name IF NOT EXISTS FOR (n:Place) ON (n.name)",
    "CREATE INDEX organisation_name IF NOT EXISTS FOR (n:Organisation) ON (n.name)",
]

# Statement that wipes the database. Used to make ``load`` idempotent across
# re-runs while developing.
CLEAR_STATEMENT = """
    MATCH (n)
    CALL (n) {
        DETACH DELETE n
    } IN TRANSACTIONS OF 10000 ROWS
"""
