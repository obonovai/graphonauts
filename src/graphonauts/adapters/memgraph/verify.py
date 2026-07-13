"""Memgraph verify queries -- counts per label and per relationship type.

Identical in shape to ``adapters/neo4j/verify.py``: same labels, same edge
types, same canonical entity names. The same ``EXPECTED_COUNTS_SF1`` dict in
``base/ldbc_snb.py`` gates both adapters.

Like Neo4j, Memgraph stores the multi-valued person properties (email,
language) as Cypher list properties on Person nodes (Composite variant).
``Person_email`` and ``Person_speaks`` are reported via ``UNWIND`` counts so
the totals can be cross-checked against Postgres's junction-table counts.
"""

from graphonauts.base.verify import VerifyQuery

VERIFY_QUERIES: list[VerifyQuery] = [
    # --- Vertex counts ---
    VerifyQuery("Person", "MATCH (n:Person) RETURN count(n) AS count"),
    VerifyQuery("Forum", "MATCH (n:Forum) RETURN count(n) AS count"),
    VerifyQuery("Post", "MATCH (n:Post) RETURN count(n) AS count"),
    VerifyQuery("Comment", "MATCH (n:Comment) RETURN count(n) AS count"),
    VerifyQuery("Tag", "MATCH (n:Tag) RETURN count(n) AS count"),
    VerifyQuery("TagClass", "MATCH (n:TagClass) RETURN count(n) AS count"),
    VerifyQuery("Place", "MATCH (n:Place) RETURN count(n) AS count"),
    VerifyQuery("Organisation", "MATCH (n:Organisation) RETURN count(n) AS count"),
    # --- Multi-valued person properties (stored as Cypher lists) ---
    VerifyQuery("Person_email", "MATCH (p:Person) UNWIND p.email AS e RETURN count(e) AS count"),
    VerifyQuery("Person_speaks", "MATCH (p:Person) UNWIND p.language AS l RETURN count(l) AS count"),
    # --- Edge counts ---
    VerifyQuery("KNOWS", "MATCH ()-[r:KNOWS]->() RETURN count(r) AS count"),
    VerifyQuery("LIKES_POST", "MATCH (:Person)-[r:LIKES]->(:Post) RETURN count(r) AS count"),
    VerifyQuery("LIKES_COMMENT", "MATCH (:Person)-[r:LIKES]->(:Comment) RETURN count(r) AS count"),
    VerifyQuery("HAS_INTEREST", "MATCH ()-[r:HAS_INTEREST]->() RETURN count(r) AS count"),
    VerifyQuery("STUDY_AT", "MATCH ()-[r:STUDY_AT]->() RETURN count(r) AS count"),
    VerifyQuery("WORK_AT", "MATCH ()-[r:WORK_AT]->() RETURN count(r) AS count"),
    VerifyQuery(
        "PERSON_IS_LOCATED_IN",
        "MATCH (:Person)-[r:IS_LOCATED_IN]->(:Place) RETURN count(r) AS count",
    ),
    VerifyQuery("HAS_MODERATOR", "MATCH ()-[r:HAS_MODERATOR]->() RETURN count(r) AS count"),
    VerifyQuery("HAS_MEMBER", "MATCH ()-[r:HAS_MEMBER]->() RETURN count(r) AS count"),
    VerifyQuery("CONTAINER_OF", "MATCH ()-[r:CONTAINER_OF]->() RETURN count(r) AS count"),
    VerifyQuery(
        "FORUM_HAS_TAG",
        "MATCH (:Forum)-[r:HAS_TAG]->(:Tag) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "POST_HAS_TAG",
        "MATCH (:Post)-[r:HAS_TAG]->(:Tag) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "POST_HAS_CREATOR",
        "MATCH (:Post)-[r:HAS_CREATOR]->(:Person) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "POST_IS_LOCATED_IN",
        "MATCH (:Post)-[r:IS_LOCATED_IN]->(:Place) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "COMMENT_HAS_CREATOR",
        "MATCH (:Comment)-[r:HAS_CREATOR]->(:Person) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "COMMENT_IS_LOCATED_IN",
        "MATCH (:Comment)-[r:IS_LOCATED_IN]->(:Place) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "COMMENT_HAS_TAG",
        "MATCH (:Comment)-[r:HAS_TAG]->(:Tag) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "REPLY_OF_POST",
        "MATCH (:Comment)-[r:REPLY_OF]->(:Post) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "REPLY_OF_COMMENT",
        "MATCH (:Comment)-[r:REPLY_OF]->(:Comment) RETURN count(r) AS count",
    ),
    VerifyQuery(
        "PLACE_IS_PART_OF",
        "MATCH (:Place)-[r:IS_PART_OF]->(:Place) RETURN count(r) AS count",
    ),
    VerifyQuery("HAS_TYPE", "MATCH ()-[r:HAS_TYPE]->() RETURN count(r) AS count"),
    VerifyQuery("IS_SUBCLASS_OF", "MATCH ()-[r:IS_SUBCLASS_OF]->() RETURN count(r) AS count"),
    VerifyQuery(
        "ORGANISATION_IS_LOCATED_IN",
        "MATCH (:Organisation)-[r:IS_LOCATED_IN]->(:Place) RETURN count(r) AS count",
    ),
]
