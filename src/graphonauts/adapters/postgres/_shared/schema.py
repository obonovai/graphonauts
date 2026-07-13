"""PostgreSQL DDL for the LDBC SNB Interactive v1 schema.

Schema design follows the relational reference impl pattern: each vertex label
becomes a table; many-to-many edges become junction tables; one-to-many edges
become FK columns on the "many" side (e.g. ``post.creator_person_id``).

**CSV variant assumed**: ``CsvMergeForeign + StringDateFormatter``.
With the merged FK layout, a vertex's outgoing single-cardinality edges are
merged into the vertex's own CSV file as FK columns, so ``post_0_0.csv``
already carries ``creator_person_id``, ``forum_id``, ``place_id`` -- no
separate edge file needed for those. Dedicated edge files exist only for
many-to-many edges (``knows``, ``likes``, ``hasInterest``, membership, tag
attachment) and edges with extra properties.

**StringDateFormatter**: timestamp columns arrive as ISO 8601 strings
(``2010-01-01T00:00:00.000+0000``); birthdays as ISO dates (``1989-01-08``).
Postgres ``COPY`` parses both natively into native ``TIMESTAMP WITH TIME
ZONE`` and ``DATE`` columns -- no client-side conversion, no
``to_timestamp()`` at query time, real date semantics for range queries and
date functions. The two ``classYear`` / ``workFrom`` fields stay ``INTEGER``
because they are calendar years, not full dates.

**Indexes** are created post-load via ``INDEX_STATEMENTS`` (see
docs/loading/postgres.md: indexes are part of the loaded dataset, not the
per-query benchmark, and are created exactly once after data ingest).

This is a working baseline; column names and exact types may need a small
adjustment when validated against the user's downloaded SF1 archive header
files. See ``docs/loading/postgres.md``.
"""

# Order matters: parents before children for CREATE; reversed for DROP CASCADE.
CREATE_STATEMENTS: list[str] = [
    # --- Static data: places, organisations, tags ---
    """
    CREATE TABLE place (
        id        BIGINT PRIMARY KEY,
        name      TEXT NOT NULL,
        url       TEXT,
        type      TEXT NOT NULL,                          -- City | Country | Continent
        partof_id BIGINT REFERENCES place(id)             -- City->Country, Country->Continent
    )
    """,
    """
    CREATE TABLE tag_class (
        id                  BIGINT PRIMARY KEY,
        name                TEXT NOT NULL,
        url                 TEXT,
        subclass_of_id      BIGINT REFERENCES tag_class(id)
    )
    """,
    """
    CREATE TABLE tag (
        id           BIGINT PRIMARY KEY,
        name         TEXT NOT NULL,
        url          TEXT,
        tag_class_id BIGINT REFERENCES tag_class(id)
    )
    """,
    """
    CREATE TABLE organisation (
        id        BIGINT PRIMARY KEY,
        type      TEXT NOT NULL,                          -- University | Company
        name      TEXT NOT NULL,
        url       TEXT,
        place_id  BIGINT REFERENCES place(id)
    )
    """,
    # --- Persons and multi-valued person properties ---
    """
    CREATE TABLE person (
        id            BIGINT PRIMARY KEY,
        first_name    TEXT NOT NULL,
        last_name     TEXT NOT NULL,
        gender        TEXT,
        birthday      DATE,
        creation_date TIMESTAMP WITH TIME ZONE NOT NULL,
        location_ip   TEXT,
        browser_used  TEXT,
        place_id      BIGINT REFERENCES place(id)         -- IS_LOCATED_IN city
    )
    """,
    """
    CREATE TABLE person_email (
        person_id BIGINT NOT NULL REFERENCES person(id),
        email     TEXT   NOT NULL,
        PRIMARY KEY (person_id, email)
    )
    """,
    """
    CREATE TABLE person_speaks (
        person_id BIGINT NOT NULL REFERENCES person(id),
        language  TEXT   NOT NULL,
        PRIMARY KEY (person_id, language)
    )
    """,
    # --- Person-Person and Person-Tag/Org edges ---
    """
    CREATE TABLE knows (
        person_id     BIGINT NOT NULL REFERENCES person(id),
        friend_id     BIGINT NOT NULL REFERENCES person(id),
        creation_date TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (person_id, friend_id)
    )
    """,
    """
    CREATE TABLE has_interest (
        person_id BIGINT NOT NULL REFERENCES person(id),
        tag_id    BIGINT NOT NULL REFERENCES tag(id),
        PRIMARY KEY (person_id, tag_id)
    )
    """,
    """
    CREATE TABLE study_at (
        person_id       BIGINT NOT NULL REFERENCES person(id),
        organisation_id BIGINT NOT NULL REFERENCES organisation(id),
        class_year      INTEGER,
        PRIMARY KEY (person_id, organisation_id)
    )
    """,
    """
    CREATE TABLE work_at (
        person_id       BIGINT NOT NULL REFERENCES person(id),
        organisation_id BIGINT NOT NULL REFERENCES organisation(id),
        work_from       INTEGER,
        PRIMARY KEY (person_id, organisation_id)
    )
    """,
    # --- Forum and forum edges ---
    """
    CREATE TABLE forum (
        id                  BIGINT PRIMARY KEY,
        title               TEXT NOT NULL,
        creation_date       TIMESTAMP WITH TIME ZONE NOT NULL,
        moderator_person_id BIGINT REFERENCES person(id)
    )
    """,
    """
    CREATE TABLE forum_has_member (
        forum_id  BIGINT NOT NULL REFERENCES forum(id),
        person_id BIGINT NOT NULL REFERENCES person(id),
        join_date TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (forum_id, person_id)
    )
    """,
    """
    CREATE TABLE forum_has_tag (
        forum_id BIGINT NOT NULL REFERENCES forum(id),
        tag_id   BIGINT NOT NULL REFERENCES tag(id),
        PRIMARY KEY (forum_id, tag_id)
    )
    """,
    # --- Post and post edges ---
    """
    CREATE TABLE post (
        id                BIGINT PRIMARY KEY,
        image_file        TEXT,
        creation_date     TIMESTAMP WITH TIME ZONE NOT NULL,
        location_ip       TEXT,
        browser_used      TEXT,
        language          TEXT,
        content           TEXT,
        length            INTEGER,
        creator_person_id BIGINT NOT NULL REFERENCES person(id),
        forum_id          BIGINT NOT NULL REFERENCES forum(id),
        place_id          BIGINT NOT NULL REFERENCES place(id)
    )
    """,
    """
    CREATE TABLE post_has_tag (
        post_id BIGINT NOT NULL REFERENCES post(id),
        tag_id  BIGINT NOT NULL REFERENCES tag(id),
        PRIMARY KEY (post_id, tag_id)
    )
    """,
    """
    CREATE TABLE likes_post (
        person_id     BIGINT NOT NULL REFERENCES person(id),
        post_id       BIGINT NOT NULL REFERENCES post(id),
        creation_date TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (person_id, post_id)
    )
    """,
    # --- Comment and comment edges ---
    """
    CREATE TABLE comment (
        id                  BIGINT PRIMARY KEY,
        creation_date       TIMESTAMP WITH TIME ZONE NOT NULL,
        location_ip         TEXT,
        browser_used        TEXT,
        content             TEXT,
        length              INTEGER,
        creator_person_id   BIGINT NOT NULL REFERENCES person(id),
        place_id            BIGINT NOT NULL REFERENCES place(id),
        reply_of_post_id    BIGINT REFERENCES post(id),
        reply_of_comment_id BIGINT REFERENCES comment(id)
    )
    """,
    """
    CREATE TABLE comment_has_tag (
        comment_id BIGINT NOT NULL REFERENCES comment(id),
        tag_id     BIGINT NOT NULL REFERENCES tag(id),
        PRIMARY KEY (comment_id, tag_id)
    )
    """,
    """
    CREATE TABLE likes_comment (
        person_id     BIGINT NOT NULL REFERENCES person(id),
        comment_id    BIGINT NOT NULL REFERENCES comment(id),
        creation_date TIMESTAMP WITH TIME ZONE NOT NULL,
        PRIMARY KEY (person_id, comment_id)
    )
    """,
]

# Drop in reverse dependency order. Cascades handle FKs.
DROP_STATEMENT = """
    DROP TABLE IF EXISTS
        likes_comment, comment_has_tag, comment,
        likes_post, post_has_tag, post,
        forum_has_tag, forum_has_member, forum,
        work_at, study_at, has_interest, knows,
        person_speaks, person_email, person,
        organisation, tag, tag_class, place
    CASCADE
"""

# --- Indices (created post-load; see docs/loading/postgres.md) -------------
#
# Schema designed for indexed-vs-non-indexed comparison (see
# docs/loading/postgres.md, "Index strategy"):
# Person.id, Person.email, Person.creationDate are indexed; Person.firstName,
# lastName, locationIP, browserUsed are deliberately not, so Q-S1/Q-S2 and
# Q-S3/Q-S4 can target the same table without modifying the index environment.
#
# PRIMARY KEY constraints already create a unique B-tree on the PK; explicit
# CREATE INDEX statements here cover non-PK indexed properties and FK columns
# that participate in joins.
INDEX_STATEMENTS: list[str] = [
    # Person indexed properties (Q-S1, Q-S3, Q-S6 use these)
    "CREATE INDEX idx_person_email ON person_email(email)",
    "CREATE INDEX idx_person_creation_date ON person(creation_date)",
    # Cat A-E catalog: indexed creationDate sorts on Post (Q-A4) and
    # Comment (Q-G1); Place.name indexed for cross-engine symmetry.
    "CREATE INDEX idx_post_creation_date ON post(creation_date)",
    "CREATE INDEX idx_comment_creation_date ON comment(creation_date)",
    "CREATE INDEX idx_place_name ON place(name)",
    # Edge table FK columns -- the trailing FK is not the leading PK col and
    # therefore not auto-indexed by the composite primary key.
    "CREATE INDEX idx_knows_friend ON knows(friend_id)",
    "CREATE INDEX idx_has_interest_tag ON has_interest(tag_id)",
    "CREATE INDEX idx_study_at_org ON study_at(organisation_id)",
    "CREATE INDEX idx_work_at_org ON work_at(organisation_id)",
    "CREATE INDEX idx_forum_has_member_person ON forum_has_member(person_id)",
    "CREATE INDEX idx_forum_has_tag_tag ON forum_has_tag(tag_id)",
    "CREATE INDEX idx_post_has_tag_tag ON post_has_tag(tag_id)",
    "CREATE INDEX idx_likes_post_post ON likes_post(post_id)",
    "CREATE INDEX idx_likes_comment_comment ON likes_comment(comment_id)",
    "CREATE INDEX idx_comment_has_tag_tag ON comment_has_tag(tag_id)",
    # Frequently-joined FK columns on vertex tables
    "CREATE INDEX idx_person_place ON person(place_id)",
    "CREATE INDEX idx_post_creator ON post(creator_person_id)",
    "CREATE INDEX idx_post_forum ON post(forum_id)",
    "CREATE INDEX idx_post_place ON post(place_id)",
    "CREATE INDEX idx_comment_creator ON comment(creator_person_id)",
    "CREATE INDEX idx_comment_place ON comment(place_id)",
    "CREATE INDEX idx_comment_reply_post ON comment(reply_of_post_id)",
    "CREATE INDEX idx_comment_reply_comment ON comment(reply_of_comment_id)",
    "CREATE INDEX idx_forum_moderator ON forum(moderator_person_id)",
    "CREATE INDEX idx_organisation_place ON organisation(place_id)",
    "CREATE INDEX idx_tag_tag_class ON tag(tag_class_id)",
]
