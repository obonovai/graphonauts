"""PostgreSQL verify queries.

Vertex labels map to the corresponding tables (one ``COUNT(*)`` per table).
Edge counts come from the appropriate table:
- M-N edges have their own table -> ``COUNT(*)``.
- 1-N edges live as FK columns on a vertex table -> ``COUNT(*) WHERE fk IS NOT NULL``.

Names match ``base.ldbc_snb.VERTEX_LABELS`` and ``EDGE_TYPES`` so the verify
command can look up expected counts without translation.
"""

from graphonauts.base.verify import VerifyQuery

VERIFY_QUERIES: list[VerifyQuery] = [
    # --- Vertex counts ---
    VerifyQuery("Person", "SELECT COUNT(*) AS count FROM person"),
    VerifyQuery("Forum", "SELECT COUNT(*) AS count FROM forum"),
    VerifyQuery("Post", "SELECT COUNT(*) AS count FROM post"),
    VerifyQuery("Comment", "SELECT COUNT(*) AS count FROM comment"),
    VerifyQuery("Tag", "SELECT COUNT(*) AS count FROM tag"),
    VerifyQuery("TagClass", "SELECT COUNT(*) AS count FROM tag_class"),
    VerifyQuery("Place", "SELECT COUNT(*) AS count FROM place"),
    VerifyQuery("Organisation", "SELECT COUNT(*) AS count FROM organisation"),
    # --- Multi-valued person properties ---
    VerifyQuery("Person_email", "SELECT COUNT(*) AS count FROM person_email"),
    VerifyQuery("Person_speaks", "SELECT COUNT(*) AS count FROM person_speaks"),
    # --- Edges (M-N tables) ---
    VerifyQuery("KNOWS", "SELECT COUNT(*) AS count FROM knows"),
    VerifyQuery("LIKES_POST", "SELECT COUNT(*) AS count FROM likes_post"),
    VerifyQuery("LIKES_COMMENT", "SELECT COUNT(*) AS count FROM likes_comment"),
    VerifyQuery("HAS_INTEREST", "SELECT COUNT(*) AS count FROM has_interest"),
    VerifyQuery("STUDY_AT", "SELECT COUNT(*) AS count FROM study_at"),
    VerifyQuery("WORK_AT", "SELECT COUNT(*) AS count FROM work_at"),
    VerifyQuery("HAS_MEMBER", "SELECT COUNT(*) AS count FROM forum_has_member"),
    VerifyQuery("FORUM_HAS_TAG", "SELECT COUNT(*) AS count FROM forum_has_tag"),
    VerifyQuery("POST_HAS_TAG", "SELECT COUNT(*) AS count FROM post_has_tag"),
    VerifyQuery("COMMENT_HAS_TAG", "SELECT COUNT(*) AS count FROM comment_has_tag"),
    # --- Edges (FK columns on vertex tables) ---
    VerifyQuery("PERSON_IS_LOCATED_IN", "SELECT COUNT(*) AS count FROM person WHERE place_id IS NOT NULL"),
    VerifyQuery("HAS_MODERATOR", "SELECT COUNT(*) AS count FROM forum WHERE moderator_person_id IS NOT NULL"),
    VerifyQuery("CONTAINER_OF", "SELECT COUNT(*) AS count FROM post WHERE forum_id IS NOT NULL"),
    VerifyQuery("POST_HAS_CREATOR", "SELECT COUNT(*) AS count FROM post WHERE creator_person_id IS NOT NULL"),
    VerifyQuery("POST_IS_LOCATED_IN", "SELECT COUNT(*) AS count FROM post WHERE place_id IS NOT NULL"),
    VerifyQuery("COMMENT_HAS_CREATOR", "SELECT COUNT(*) AS count FROM comment WHERE creator_person_id IS NOT NULL"),
    VerifyQuery("COMMENT_IS_LOCATED_IN", "SELECT COUNT(*) AS count FROM comment WHERE place_id IS NOT NULL"),
    VerifyQuery("REPLY_OF_POST", "SELECT COUNT(*) AS count FROM comment WHERE reply_of_post_id IS NOT NULL"),
    VerifyQuery("REPLY_OF_COMMENT", "SELECT COUNT(*) AS count FROM comment WHERE reply_of_comment_id IS NOT NULL"),
    VerifyQuery("PLACE_IS_PART_OF", "SELECT COUNT(*) AS count FROM place WHERE partof_id IS NOT NULL"),
    VerifyQuery("HAS_TYPE", "SELECT COUNT(*) AS count FROM tag WHERE tag_class_id IS NOT NULL"),
    VerifyQuery("IS_SUBCLASS_OF", "SELECT COUNT(*) AS count FROM tag_class WHERE subclass_of_id IS NOT NULL"),
    VerifyQuery("ORGANISATION_IS_LOCATED_IN", "SELECT COUNT(*) AS count FROM organisation WHERE place_id IS NOT NULL"),
]
