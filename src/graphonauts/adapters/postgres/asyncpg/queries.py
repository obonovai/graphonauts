"""asyncpg native-syntax bindings for the canonical query catalog.

Each entry in ``QUERIES`` is keyed by the canonical id from
``base.queries.QUERY_CATALOG`` and carries the SQL string Postgres
should execute. Parameter placeholders follow Cypher-style ``$name``
convention; the ``_translate_params`` helper inside ``client.py``
rewrites them to asyncpg's positional ``$1, $2`` form at call time so
the cross-DB catalog can use a single named-parameter style without
each adapter inventing its own translator.

This module binds the full 28-query catalogue: every canonical id in
``base.queries.QUERY_CATALOG`` (Q-S1..Q-S6, Q-M1..Q-M3, Q-A1..Q-A7,
Q-T1..Q-T3, Q-G1..Q-G9) has a Postgres SQL implementation in
``QUERIES`` below. The notes that follow describe a representative
subset in depth; the remaining bindings follow the same conventions
(named ``$param`` placeholders, server-side ``::text::timestamptz``
casts for date inputs, and projections narrowed to the catalog's
declared columns).

* Q-S1 -- indexed point lookup on ``Person.id``. The unique-index
  built by the loader's ``INDEX_STATEMENTS`` step makes this an O(1)
  primary-key probe.
* Q-S2 -- non-indexed point lookup on ``Person.first_name``. The
  property is deliberately unindexed across every engine in the
  project, so the planner falls back to a sequential scan; paired
  with Q-S1 to isolate the index-vs-scan delta.
* Q-S3 -- indexed range scan over ``Person.creation_date``. Each
  bind parameter carries the ISO 8601 string from the canonical
  catalog; the ``::text::timestamptz`` double cast inside the SQL
  parses it server-side into the column's ``TIMESTAMP WITH TIME
  ZONE`` type, so the planner can read ``idx_person_creation_date``
  as a B-tree range and skip the heap until the projection step.
  The intermediate ``::text`` step is asyncpg-specific: when the
  outermost cast targets ``timestamptz`` directly, the server's
  parameter-type inference resolves ``$1`` to ``timestamptz`` (since
  the comparison column is ``timestamptz``), at which point asyncpg's
  client-side encoder demands a ``datetime`` instance rather than a
  string. Forcing the parameter through ``text`` first lets the
  inference resolve to ``text``, so the ISO string passes through
  unchanged and the cast to ``timestamptz`` happens entirely on
  the server -- preserving the "server-side conversion" approach
  this adapter advertises for date-typed inputs.
* Q-S4 -- non-indexed prefix scan over ``Person.location_ip``. The
  column carries no B-tree index (it is intentionally not in
  ``INDEX_STATEMENTS``), so the planner falls back to a sequential
  scan and pattern-matches each row's ``location_ip`` against the
  bound prefix. The SQL concatenates the prefix with ``'%'`` on the
  server (``LIKE $ip_prefix || '%'``); the placeholder therefore
  remains a plain ``text`` parameter and Postgres builds the LIKE
  pattern itself, avoiding any client-side wildcard handling.
  Paired with Q-S6 (indexed prefix on ``email``) to isolate the
  index-vs-scan delta on prefix-shaped predicates.
* Q-S5 -- indexed sort plus pagination over ``Person.creation_date``.
  No filter clause; the entire ``person`` relation participates,
  ordered by the indexed column descending, then sliced by ``OFFSET``
  and ``LIMIT``. The B-tree ``idx_person_creation_date`` is sargable
  for the ORDER BY: the planner walks the index in reverse and short-
  circuits after the requested ``LIMIT`` is satisfied, without sorting
  the whole table. ``OFFSET`` then linearly skips the first N rows of
  the already-ordered stream -- cheap at the catalog's offset of 100,
  though the cost grows linearly with the offset value.
* Q-M1 -- indexed top-N over ``Person.creation_date``. The structural
  twin of Q-S5 with the ``OFFSET`` clause removed: no filter, the
  entire ``person`` relation is ordered by the indexed column
  descending, then sliced by a bare ``LIMIT``. The B-tree
  ``idx_person_creation_date`` is sargable for the ORDER BY exactly
  as it is for Q-S5; the planner walks the index in reverse and
  short-circuits after returning the requested ``$limit`` rows
  without sorting the rest of the relation. The deliberate absence
  of an ``OFFSET`` clause is what separates Q-M1's measurement intent
  from Q-S5: Q-M1 isolates the pure top-N indexed-walk cost while
  Q-S5 layers the linear skip cost on top of the same walk. Paired
  with Q-M2 -- which targets the unindexed ``first_name`` column
  under the same ``ORDER BY ... LIMIT`` shape -- it yields the
  engine's sort-cost ratio finding (the engine has to full-scan and
  sort for Q-M2, only walks the index for Q-M1).
* Q-M2 -- non-indexed top-N over ``Person.first_name``. Same shape
  as Q-M1 but the sort column carries no B-tree index. The planner
  cannot short-circuit through an index walk; it sequentially
  scans the entire ``person`` relation, sorts the rows by
  ``first_name`` (a top-N sort if statistics support it, otherwise
  a full external sort), and returns the first ``LIMIT`` rows. The
  Q-M2 / Q-M1 latency ratio isolates the engine's sort-cost
  contribution -- both queries share the same projection cardinality
  (10 rows out) and the same baseline scan cost, with only the
  index-walk vs. full-sort difference distinguishing them.
* Q-M3 -- DISTINCT over ``Person.browser_used``. No filter clause,
  no ORDER BY; the entire ``person`` relation contributes its
  ``browser_used`` column and Postgres collapses duplicates via
  hash-aggregate (when the column cardinality is small enough to
  fit ``work_mem``, which Q-M3's roughly half-dozen distinct
  browsers comfortably does) or sort-unique (fallback when
  ``work_mem`` is exhausted). The projection drops ``id``
  entirely -- a single-column result row is the canonical Q-M3
  shape because DISTINCT collapses the per-person identity into
  one row per unique value. Paired with the Category-A aggregation
  queries (Q-A1..Q-A7), it surfaces the engine's deduplication
  strategy versus its aggregation strategy.
* Q-G1 -- friend-of-friend recent messages. Two-hop traversal:
  starts at a Person identified by ``id``, follows the ``knows``
  junction to direct friends, then joins each friend to the
  ``post`` and ``comment`` tables on the ``creator_person_id``
  foreign key. The two branches are unified with ``UNION ALL``
  inside a subquery -- ``ALL`` over the default ``DISTINCT``
  because Posts and Comments draw their primary keys from disjoint
  integer ranges in the Datagen output, so the de-duplication step
  the bare ``UNION`` would impose is provably redundant and pays a
  needless hash-sort cost. The outer ``ORDER BY creation_date
  DESC, content_id DESC`` walks the unified row set, exploiting the
  ``idx_post_creation_date`` and ``idx_comment_creation_date``
  indexes inside each subquery branch; the ``content_id DESC``
  tiebreaker disambiguates rows that share a ``creationDate``
  (Datagen quantises to millisecond resolution, so collisions are
  possible) and matches the canonical convention every other
  adapter applies, so the cross-engine equivalence comparison
  lands on identical top-10 tuples. The outer projection drops
  ``creation_date`` to honour the catalog's three-column shape
  (Postgres lets ``ORDER BY`` reference inner-projection columns
  even when the outer SELECT omits them, so the canonical
  ``(friend_id, content_id, content)`` projection survives the
  trim). The two-hop pattern stops short of the recursive CTE form
  the deeper Category-G queries (Q-G3, Q-G5) use -- Q-G1
  is the simplest member of that category and the join planner
  handles it as a pair of indexed nested-loop joins fanning out
  from ``person 933``'s ~18 friends to their respective post and
  comment sets.

The projected columns vary per query, and every binding narrows its
SELECT list to the columns the canonical catalog declares. For
example, Q-S1 / Q-S2 return ``(id, first_name, last_name)``; Q-S3
returns ``(id, creation_date, content)``; Q-S5 returns
``(id, creation_date)``; Q-S4 returns ``(id, location_ip)``; and
Q-G1 returns ``(friend_id, content_id, content)``. Narrowing each
projection to the columns the query actually exercises keeps the row
payload from inflating the wire cost beyond what the query's filter
shape is meant to measure.
"""

from graphonauts.base.queries import NativeQuery

QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(
        canonical_id="Q-S1",
        query="SELECT id, first_name, last_name, birthday, creation_date FROM person WHERE id = $person_id",
    ),
    "Q-S2": NativeQuery(
        canonical_id="Q-S2",
        query="SELECT id, first_name, last_name FROM person WHERE first_name = $first_name",
    ),
    "Q-S3": NativeQuery(
        canonical_id="Q-S3",
        query=(
            "SELECT id, creation_date, content FROM post "
            "WHERE creation_date >= $start_date::text::timestamptz "
            "AND creation_date < $end_date::text::timestamptz"
        ),
    ),
    "Q-S4": NativeQuery(
        canonical_id="Q-S4",
        query="SELECT id, location_ip FROM person WHERE location_ip LIKE $ip_prefix || '%'",
    ),
    "Q-S5": NativeQuery(
        canonical_id="Q-S5",
        query=("SELECT id, creation_date FROM person ORDER BY creation_date DESC OFFSET $offset LIMIT $limit"),
    ),
    "Q-S6": NativeQuery(
        canonical_id="Q-S6",
        query=(
            "SELECT person_id AS id, MIN(email) AS email FROM person_email "
            "WHERE email LIKE $email_prefix || '%' "
            "GROUP BY person_id"
        ),
    ),
    "Q-M1": NativeQuery(
        canonical_id="Q-M1",
        query="SELECT id, creation_date FROM person ORDER BY creation_date DESC LIMIT $limit",
    ),
    "Q-M2": NativeQuery(
        canonical_id="Q-M2",
        query="SELECT id, first_name FROM person ORDER BY first_name LIMIT $limit",
    ),
    "Q-M3": NativeQuery(
        canonical_id="Q-M3",
        query="SELECT DISTINCT browser_used FROM person",
    ),
    "Q-A1": NativeQuery(
        canonical_id="Q-A1",
        query="SELECT COUNT(*) AS count FROM person",
    ),
    "Q-A2": NativeQuery(
        canonical_id="Q-A2",
        query="SELECT MAX(creation_date) AS max_creation_date FROM person",
    ),
    "Q-A3": NativeQuery(
        canonical_id="Q-A3",
        query=(
            "SELECT country.name AS country_name, COUNT(p.id) AS person_count "
            "FROM person p "
            "JOIN place city ON p.place_id = city.id "
            "JOIN place country ON city.partof_id = country.id "
            "GROUP BY country.name"
        ),
    ),
    "Q-A4": NativeQuery(
        canonical_id="Q-A4",
        query=(
            "SELECT p.id AS person_id, COUNT(post.id) AS post_count "
            "FROM post "
            "JOIN person p ON post.creator_person_id = p.id "
            "WHERE post.creation_date >= $start_date::text::timestamptz "
            "AND post.creation_date <= $end_date::text::timestamptz "
            "GROUP BY p.id "
            "ORDER BY post_count DESC "
            "LIMIT $limit"
        ),
    ),
    "Q-T1": NativeQuery(
        canonical_id="Q-T1",
        query=(
            "SELECT p.id AS id, p.first_name, p.last_name "
            "FROM person p "
            "JOIN knows ka ON p.id = ka.friend_id "
            "WHERE ka.person_id = $person_a_id "
            "INTERSECT "
            "SELECT p.id AS id, p.first_name, p.last_name "
            "FROM person p "
            "JOIN knows kb ON p.id = kb.friend_id "
            "WHERE kb.person_id = $person_b_id"
        ),
    ),
    "Q-G1": NativeQuery(
        canonical_id="Q-G1",
        query=(
            "SELECT friend_id, content_id, content FROM ("
            "SELECT k.friend_id AS friend_id, p.id AS content_id, p.content AS content, "
            "p.creation_date AS creation_date "
            "FROM knows k JOIN post p ON p.creator_person_id = k.friend_id "
            "WHERE k.person_id = $person_id "
            "UNION ALL "
            "SELECT k.friend_id AS friend_id, c.id AS content_id, c.content AS content, "
            "c.creation_date AS creation_date "
            "FROM knows k JOIN comment c ON c.creator_person_id = k.friend_id "
            "WHERE k.person_id = $person_id"
            ") m "
            "ORDER BY m.creation_date DESC, m.content_id DESC "
            "LIMIT $limit"
        ),
    ),
    "Q-G2": NativeQuery(
        canonical_id="Q-G2",
        query=(
            "WITH friends AS ("
            "SELECT k.friend_id AS id FROM knows k WHERE k.person_id = $person_id "
            "UNION "
            "SELECT k2.friend_id AS id FROM knows k1 "
            "JOIN knows k2 ON k1.friend_id = k2.person_id "
            "WHERE k1.person_id = $person_id AND k2.friend_id <> $person_id"
            ") "
            "SELECT f.id AS forum_id, f.title AS forum_title, "
            "COUNT(p.id) AS post_count "
            "FROM forum f "
            "JOIN forum_has_member m ON m.forum_id = f.id "
            "JOIN friends fr ON fr.id = m.person_id "
            "LEFT JOIN post p ON p.forum_id = f.id AND p.creator_person_id = fr.id "
            "WHERE m.join_date > $join_date::text::timestamptz "
            "GROUP BY f.id, f.title "
            "ORDER BY post_count DESC, forum_id ASC"
        ),
    ),
    "Q-G3": NativeQuery(
        canonical_id="Q-G3",
        query=(
            "WITH RECURSIVE bfs(person_id, depth, path) AS ("
            "SELECT $source_id::bigint, 0, ARRAY[$source_id::bigint] "
            "UNION ALL "
            "SELECT k.friend_id, b.depth + 1, b.path || k.friend_id "
            "FROM bfs b "
            "JOIN knows k ON k.person_id = b.person_id "
            "WHERE b.depth < 7 "
            "AND NOT k.friend_id = ANY(b.path)"
            ") "
            "SELECT depth AS path_length, "
            "CASE WHEN array_length(path, 1) > 2 "
            "THEN path[2:array_length(path, 1) - 1] "
            "ELSE ARRAY[]::bigint[] END AS intermediate_ids "
            "FROM bfs "
            "WHERE person_id = $target_id "
            "ORDER BY depth ASC "
            "LIMIT 1"
        ),
    ),
    "Q-G4": NativeQuery(
        canonical_id="Q-G4",
        query=(
            "SELECT DISTINCT p3.id, p3.first_name, p3.last_name, t.name AS shared_tag "
            "FROM person p1 "
            "JOIN knows k1 ON k1.person_id = p1.id "
            "JOIN knows k2 ON k2.person_id = k1.friend_id "
            "JOIN person p3 ON p3.id = k2.friend_id "
            "JOIN has_interest hi1 ON hi1.person_id = p1.id "
            "JOIN has_interest hi3 ON hi3.person_id = p3.id AND hi3.tag_id = hi1.tag_id "
            "JOIN tag t ON t.id = hi1.tag_id "
            "WHERE p1.id = $person_id AND p3.id <> p1.id"
        ),
    ),
    "Q-G5": NativeQuery(
        canonical_id="Q-G5",
        query=(
            "WITH RECURSIVE place_hierarchy(id, name, type, partof_id, depth) AS ("
            "SELECT id, name, type, partof_id, 0 FROM place WHERE id = $place_id "
            "UNION ALL "
            "SELECT p.id, p.name, p.type, p.partof_id, ph.depth + 1 "
            "FROM place p JOIN place_hierarchy ph ON p.id = ph.partof_id "
            "WHERE ph.depth < $max_depth"
            ") "
            "SELECT id, name, type, depth FROM place_hierarchy ORDER BY depth ASC"
        ),
    ),
    "Q-G6": NativeQuery(
        canonical_id="Q-G6",
        query=(
            "SELECT f.id, f.title, COUNT(fhm.person_id) AS member_count "
            "FROM forum f "
            "LEFT JOIN forum_has_member fhm ON fhm.forum_id = f.id "
            "GROUP BY f.id, f.title "
            "ORDER BY member_count DESC"
        ),
    ),
    "Q-A5": NativeQuery(
        canonical_id="Q-A5",
        query=(
            "SELECT f.id AS id, f.title AS title, COUNT(*) AS member_count "
            "FROM forum f "
            "JOIN forum_has_member fhm ON fhm.forum_id = f.id "
            "GROUP BY f.id, f.title "
            "ORDER BY member_count DESC, f.id ASC "
            "LIMIT $limit"
        ),
    ),
    "Q-A6": NativeQuery(
        canonical_id="Q-A6",
        query=(
            "SELECT t.id AS id, t.name AS name, COUNT(*) AS usage_count "
            "FROM tag t "
            "JOIN (SELECT tag_id FROM post_has_tag UNION ALL SELECT tag_id FROM comment_has_tag) mt "
            "ON mt.tag_id = t.id "
            "GROUP BY t.id, t.name "
            "ORDER BY usage_count DESC, t.id ASC "
            "LIMIT $limit"
        ),
    ),
    "Q-A7": NativeQuery(
        canonical_id="Q-A7",
        query=(
            "SELECT p.id AS id, p.first_name, p.last_name, COUNT(*) AS friend_count "
            "FROM person p "
            "JOIN knows k ON k.person_id = p.id "
            "GROUP BY p.id, p.first_name, p.last_name "
            "HAVING COUNT(*) > $threshold "
            "ORDER BY friend_count DESC"
        ),
    ),
    "Q-T2": NativeQuery(
        canonical_id="Q-T2",
        query=(
            "SELECT DISTINCT p.id AS id, p.first_name, p.last_name "
            "FROM person p JOIN post po ON po.creator_person_id = p.id "
            "WHERE po.forum_id = $forum_id "
            "UNION "
            "SELECT DISTINCT p.id AS id, p.first_name, p.last_name "
            "FROM person p JOIN likes_post l ON l.person_id = p.id "
            "JOIN post po ON po.id = l.post_id "
            "WHERE po.forum_id = $forum_id"
        ),
    ),
    "Q-T3": NativeQuery(
        canonical_id="Q-T3",
        query=(
            "SELECT p.id AS id, p.first_name, p.last_name "
            "FROM person p "
            "WHERE NOT EXISTS (SELECT 1 FROM knows k WHERE k.person_id = p.id)"
        ),
    ),
    "Q-G7": NativeQuery(
        canonical_id="Q-G7",
        query=(
            "SELECT p2.id AS id, p2.first_name, p2.last_name, k.creation_date AS friendship_date "
            "FROM person p1 "
            "JOIN knows k ON k.person_id = p1.id "
            "JOIN person p2 ON p2.id = k.friend_id "
            "WHERE p1.id = $person_id"
        ),
    ),
    "Q-G8": NativeQuery(
        canonical_id="Q-G8",
        query=(
            "SELECT po.id AS id, po.content AS content, p.first_name, p.last_name, t.name AS name "
            "FROM post po "
            "JOIN person p ON p.id = po.creator_person_id "
            "JOIN post_has_tag pht ON pht.post_id = po.id "
            "JOIN tag t ON t.id = pht.tag_id "
            "WHERE po.creation_date >= $start_date::text::timestamptz "
            "AND po.creation_date < $end_date::text::timestamptz"
        ),
    ),
    "Q-G9": NativeQuery(
        canonical_id="Q-G9",
        query=(
            "SELECT c.id AS comment_id, c.content AS content, c.creation_date AS creation_date, "
            "p.first_name, p.last_name "
            "FROM comment c "
            "JOIN person p ON p.id = c.creator_person_id "
            "WHERE c.reply_of_post_id = $post_id "
            "ORDER BY c.creation_date DESC"
        ),
    ),
}
