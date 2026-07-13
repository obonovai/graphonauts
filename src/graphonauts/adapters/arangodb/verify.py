"""ArangoDB verify queries -- AQL counts per collection.

Vertex labels map to document collections (PascalCase, e.g. ``Person``);
LDBC edge types map to edge collections (snake_case, e.g. ``knows``,
``has_member``). The mapping is established in ``_shared/schema.py``.

Multi-valued person properties (email, language) live as document arrays
on Person; the unwound counts use ``SUM(FOR p IN Person RETURN
LENGTH(p.email))`` so they can be cross-checked against Postgres's
junction-table row counts and Neo4j/Memgraph's UNWIND counts in
``EXPECTED_COUNTS_SF1``.
"""

from graphonauts.adapters.arangodb._shared.schema import EDGE_DEFINITIONS
from graphonauts.base.verify import VerifyQuery

_VERTEX_QUERIES = [
    VerifyQuery("Person", "FOR doc IN Person COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("Forum", "FOR doc IN Forum COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("Post", "FOR doc IN Post COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("Comment", "FOR doc IN Comment COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("Tag", "FOR doc IN Tag COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("TagClass", "FOR doc IN TagClass COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("Place", "FOR doc IN Place COLLECT WITH COUNT INTO c RETURN {count: c}"),
    VerifyQuery("Organisation", "FOR doc IN Organisation COLLECT WITH COUNT INTO c RETURN {count: c}"),
]

_PERSON_MULTIVALUED = [
    VerifyQuery(
        "Person_email",
        "RETURN {count: SUM(FOR p IN Person RETURN LENGTH(p.email))}",
    ),
    VerifyQuery(
        "Person_speaks",
        "RETURN {count: SUM(FOR p IN Person RETURN LENGTH(p.language))}",
    ),
]

_EDGE_QUERIES = [
    VerifyQuery(
        canonical_key,
        f"FOR doc IN `{collection}` COLLECT WITH COUNT INTO c RETURN {{count: c}}",
    )
    for collection, canonical_key, _src, _dst in EDGE_DEFINITIONS
]

VERIFY_QUERIES: list[VerifyQuery] = [*_VERTEX_QUERIES, *_PERSON_MULTIVALUED, *_EDGE_QUERIES]
