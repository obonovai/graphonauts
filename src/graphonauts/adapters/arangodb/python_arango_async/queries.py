"""ArangoDB native-syntax bindings (AQL via python-arango-async).

Each entry in ``QUERIES`` is keyed by the canonical id from
``base.queries.QUERY_CATALOG`` and carries the AQL string the ArangoDB adapter
executes. AQL uses ``@name`` for bind parameters; ``python-arango-async``'s
``aql.execute(query, bind_vars=...)`` maps the canonical params dict's keys
(without any prefix) onto those placeholders, so the canonical ``person_id``
key resolves to ``@person_id`` automatically.

Temporal storage and comparison. The loader writes every timestamp as an
ISO-8601 UTC string (``creationDate`` / ``joinDate`` as
``YYYY-MM-DDTHH:MM:SS.sssZ``, ``birthday`` as ``YYYY-MM-DD``) because ArangoDB
has no native date type -- an ISO string is the idiomatic, portable form and,
being lexicographically ordered, sorts and range-scans exactly like the instant
it denotes. The cross-database equivalence checker folds these ISO strings onto
integer epoch-milliseconds, which is the same canonical form the Neo4j adapter
produces via ``.epochMillis``; a query may therefore return the raw stored
string and still compare equal to the reference. Temporal *columns* are hence
returned untouched (``p.creationDate``, ``e.creationDate``), and the earlier
client-side epoch conversions are gone.

Temporal *filters* need more care because the stored strings carry a
millisecond fraction and a ``Z`` suffix while the bound parameters arrive in the
``+00:00`` offset form. For a day-aligned range such as Q-S3 the raw string
comparison is both correct and index-friendly: the date prefix decides ordering
in every real row, and at the exact midnight boundary the ``.``-before-fraction
byte sorts after the ``+`` of the offset form, which lands inclusive-start and
exclusive-end on the right side. Where a bound has sub-day precision or a strict
inequality (Q-A4's inclusive ``<=`` end, Q-G2's strict ``>`` on ``joinDate``,
Q-G8's one-day window) that byte-level coincidence no longer guarantees the
neo4j instant semantics, so both sides are wrapped in ``DATE_TIMESTAMP`` to
compare true epoch-millisecond instants. That wrapping forgoes the persistent
index on the column, which is an acceptable trade for those non-index-probe
queries.

Empty ``content``. The loader stores a Post's ``content`` verbatim, so an
image-only post keeps an empty string. The reference engines surface an absent
body as ``null`` (Neo4j's ``LOAD CSV`` semantics, matched by Postgres), so the
content-bearing projections coalesce ``"" -> null`` to line up.

Projection uses the same lowercase, snake_case aliases as every other adapter
(``first_name``, ``creation_date``, ``location_ip`` ...) so the row payload
matches the canonical shape regardless of the source engine's storage
conventions. The equivalence checker compares the set of column keys, so these
names must match the Neo4j aliases exactly; their order in the object does not
matter.
"""

from graphonauts.base.queries import NativeQuery

QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(
        canonical_id="Q-S1",
        query=(
            "FOR p IN Person FILTER p._key == TO_STRING(@person_id) "
            "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName, "
            "birthday: p.birthday, creation_date: p.creationDate }"
        ),
    ),
    "Q-S2": NativeQuery(
        canonical_id="Q-S2",
        query=(
            "FOR p IN Person FILTER p.firstName == @first_name "
            "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName }"
        ),
    ),
    "Q-S3": NativeQuery(
        canonical_id="Q-S3",
        query=(
            "FOR p IN Post "
            "FILTER p.creationDate >= @start_date AND p.creationDate < @end_date "
            'RETURN { id: p.id, creation_date: p.creationDate, content: p.content == "" ? null : p.content }'
        ),
    ),
    "Q-S4": NativeQuery(
        canonical_id="Q-S4",
        query=(
            "FOR p IN Person FILTER STARTS_WITH(p.locationIP, @ip_prefix) "
            "RETURN { id: p.id, location_ip: p.locationIP }"
        ),
    ),
    "Q-S5": NativeQuery(
        canonical_id="Q-S5",
        query=(
            "FOR p IN Person SORT p.creationDate DESC LIMIT @offset, @limit "
            "RETURN { id: p.id, creation_date: p.creationDate }"
        ),
    ),
    "Q-S6": NativeQuery(
        canonical_id="Q-S6",
        query=(
            "FOR p IN Person "
            "FILTER LENGTH(p.email[* FILTER STARTS_WITH(CURRENT, @email_prefix)]) > 0 "
            "RETURN { id: p.id, email: FIRST(p.email[* FILTER STARTS_WITH(CURRENT, @email_prefix)]) }"
        ),
    ),
    "Q-M1": NativeQuery(
        canonical_id="Q-M1",
        query=(
            "FOR p IN Person SORT p.creationDate DESC LIMIT @limit RETURN { id: p.id, creation_date: p.creationDate }"
        ),
    ),
    "Q-M2": NativeQuery(
        canonical_id="Q-M2",
        query=("FOR p IN Person SORT p.firstName LIMIT @limit RETURN { id: p.id, first_name: p.firstName }"),
    ),
    "Q-M3": NativeQuery(
        canonical_id="Q-M3",
        query="FOR p IN Person RETURN DISTINCT { browser_used: p.browserUsed }",
    ),
    "Q-A1": NativeQuery(
        canonical_id="Q-A1",
        query="RETURN { count: LENGTH(Person) }",
    ),
    "Q-A2": NativeQuery(
        canonical_id="Q-A2",
        query=("FOR p IN Person COLLECT AGGREGATE m = MAX(p.creationDate) RETURN { max_creation_date: m }"),
    ),
    "Q-A3": NativeQuery(
        canonical_id="Q-A3",
        query=(
            "FOR p IN Person "
            "FOR city IN OUTBOUND p person_is_located_in "
            "FOR country IN OUTBOUND city place_is_part_of "
            "COLLECT cn = country.name WITH COUNT INTO pc "
            "RETURN { country_name: cn, person_count: pc }"
        ),
    ),
    "Q-A4": NativeQuery(
        canonical_id="Q-A4",
        query=(
            "FOR post IN Post "
            "FILTER DATE_TIMESTAMP(post.creationDate) >= DATE_TIMESTAMP(@start_date) "
            "AND DATE_TIMESTAMP(post.creationDate) <= DATE_TIMESTAMP(@end_date) "
            "FOR person IN OUTBOUND post post_has_creator "
            "COLLECT pid = person.id WITH COUNT INTO pc "
            "SORT pc DESC LIMIT @limit "
            "RETURN { person_id: pid, post_count: pc }"
        ),
    ),
    "Q-A5": NativeQuery(
        canonical_id="Q-A5",
        query=(
            "FOR f IN Forum "
            "LET member_count = LENGTH(FOR p IN 1..1 OUTBOUND f has_member RETURN 1) "
            "SORT member_count DESC, f.id ASC LIMIT @limit "
            "RETURN { id: f.id, title: f.title, member_count: member_count }"
        ),
    ),
    "Q-A6": NativeQuery(
        canonical_id="Q-A6",
        query=(
            "FOR t IN Tag "
            "LET pc = LENGTH(FOR v IN 1..1 INBOUND t post_has_tag RETURN 1) "
            "LET cc = LENGTH(FOR v IN 1..1 INBOUND t comment_has_tag RETURN 1) "
            "SORT (pc + cc) DESC, t.id ASC LIMIT @limit "
            "RETURN { id: t.id, name: t.name, usage_count: pc + cc }"
        ),
    ),
    "Q-A7": NativeQuery(
        canonical_id="Q-A7",
        query=(
            "FOR p IN Person "
            "LET friend_count = LENGTH(FOR f IN 1..1 OUTBOUND p knows RETURN 1) "
            "FILTER friend_count > @threshold "
            "SORT friend_count DESC "
            "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName, friend_count: friend_count }"
        ),
    ),
    "Q-T1": NativeQuery(
        canonical_id="Q-T1",
        query=(
            "LET a_neighbors = ("
            "FOR v IN OUTBOUND "
            "FIRST(FOR p IN Person FILTER p._key == TO_STRING(@person_a_id) RETURN p) "
            "knows RETURN v._id) "
            "LET b_neighbors = ("
            "FOR v IN OUTBOUND "
            "FIRST(FOR p IN Person FILTER p._key == TO_STRING(@person_b_id) RETURN p) "
            "knows RETURN v._id) "
            "FOR vid IN INTERSECTION(a_neighbors, b_neighbors) "
            "LET n = DOCUMENT(vid) "
            "RETURN {id: n.id, first_name: n.firstName, last_name: n.lastName}"
        ),
    ),
    "Q-T2": NativeQuery(
        canonical_id="Q-T2",
        query=(
            "LET creators = ("
            "FOR po IN 1..1 OUTBOUND CONCAT('Forum/', TO_STRING(@forum_id)) container_of "
            "FOR p IN 1..1 OUTBOUND po post_has_creator "
            "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName }"
            ") "
            "LET likers = ("
            "FOR po IN 1..1 OUTBOUND CONCAT('Forum/', TO_STRING(@forum_id)) container_of "
            "FOR p IN 1..1 INBOUND po likes_post "
            "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName }"
            ") "
            "FOR doc IN UNION_DISTINCT(creators, likers) RETURN doc"
        ),
    ),
    "Q-T3": NativeQuery(
        canonical_id="Q-T3",
        query=(
            "FOR p IN Person "
            "FILTER LENGTH(FOR f IN 1..1 OUTBOUND p knows RETURN 1) == 0 "
            "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName }"
        ),
    ),
    "Q-G1": NativeQuery(
        canonical_id="Q-G1",
        query=(
            "LET messages = ("
            "FOR f IN 1..1 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) knows "
            "FOR m IN 1..1 INBOUND f._id post_has_creator, comment_has_creator "
            "RETURN { friend_id: f.id, content_id: m.id, content: m.content, creation_date: m.creationDate }"
            ") "
            "FOR m IN messages "
            "SORT m.creation_date DESC, m.content_id DESC LIMIT @limit "
            'RETURN { friend_id: m.friend_id, content_id: m.content_id, content: m.content == "" ? null : m.content }'
        ),
    ),
    "Q-G2": NativeQuery(
        canonical_id="Q-G2",
        query=(
            "LET friends = ("
            "FOR f IN 1..2 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) knows "
            "OPTIONS { uniqueVertices: 'global', bfs: true } "
            "FILTER f.id != @person_id "
            "RETURN f"
            ") "
            "FOR friend IN friends "
            "FOR m IN has_member "
            "FILTER m._to == friend._id AND DATE_TIMESTAMP(m.joinDate) > DATE_TIMESTAMP(@join_date) "
            "LET forum = DOCUMENT(m._from) "
            "LET pc = LENGTH("
            "FOR cont IN container_of "
            "FILTER cont._from == forum._id "
            "FOR creator IN post_has_creator "
            "FILTER creator._from == cont._to AND creator._to == friend._id "
            "RETURN 1"
            ") "
            "COLLECT fid = forum.id, ftitle = forum.title AGGREGATE total_pc = SUM(pc) "
            "SORT total_pc DESC, fid ASC "
            "RETURN { forum_id: fid, forum_title: ftitle, post_count: total_pc }"
        ),
    ),
    "Q-G3": NativeQuery(
        canonical_id="Q-G3",
        query=(
            "LET path = ("
            "FOR v IN OUTBOUND SHORTEST_PATH "
            "CONCAT('Person/', TO_STRING(@source_id)) TO CONCAT('Person/', TO_STRING(@target_id)) "
            "knows RETURN v.id"
            ") "
            "FILTER LENGTH(path) > 0 "
            "RETURN { "
            "path_length: LENGTH(path) - 1, "
            "intermediate_ids: LENGTH(path) > 2 ? SLICE(path, 1, LENGTH(path) - 2) : [] "
            "}"
        ),
    ),
    "Q-G4": NativeQuery(
        canonical_id="Q-G4",
        query=(
            "FOR p2 IN 1..1 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) knows "
            "FOR p3 IN 1..1 OUTBOUND p2 knows "
            "FILTER p3.id != @person_id "
            "FOR t IN 1..1 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) has_interest "
            "FOR t3 IN 1..1 OUTBOUND p3 has_interest "
            "FILTER t3._id == t._id "
            "RETURN DISTINCT { id: p3.id, first_name: p3.firstName, last_name: p3.lastName, shared_tag: t.name }"
        ),
    ),
    "Q-G5": NativeQuery(
        canonical_id="Q-G5",
        query=(
            "FOR a, e, p IN 0..10 OUTBOUND CONCAT('Place/', TO_STRING(@place_id)) place_is_part_of "
            "FILTER LENGTH(p.edges) <= @max_depth "
            "SORT LENGTH(p.edges) "
            "RETURN { id: a.id, name: a.name, type: a.type, depth: LENGTH(p.edges) }"
        ),
    ),
    "Q-G6": NativeQuery(
        canonical_id="Q-G6",
        query=(
            "FOR f IN Forum "
            "LET member_count = LENGTH(FOR p IN 1..1 OUTBOUND f has_member RETURN 1) "
            "SORT member_count DESC "
            "RETURN { id: f.id, title: f.title, member_count: member_count }"
        ),
    ),
    "Q-G7": NativeQuery(
        canonical_id="Q-G7",
        query=(
            "FOR e IN knows "
            "FILTER e._from == CONCAT('Person/', TO_STRING(@person_id)) "
            "LET p2 = DOCUMENT(e._to) "
            "RETURN { id: p2.id, first_name: p2.firstName, last_name: p2.lastName, "
            "friendship_date: e.creationDate }"
        ),
    ),
    "Q-G8": NativeQuery(
        canonical_id="Q-G8",
        query=(
            "FOR po IN Post "
            "FILTER DATE_TIMESTAMP(po.creationDate) >= DATE_TIMESTAMP(@start_date) "
            "AND DATE_TIMESTAMP(po.creationDate) < DATE_TIMESTAMP(@end_date) "
            "FOR p IN 1..1 OUTBOUND po post_has_creator "
            "FOR t IN 1..1 OUTBOUND po post_has_tag "
            'RETURN { id: po.id, content: po.content == "" ? null : po.content, '
            "first_name: p.firstName, last_name: p.lastName, name: t.name }"
        ),
    ),
    "Q-G9": NativeQuery(
        canonical_id="Q-G9",
        query=(
            "FOR c IN 1..1 INBOUND CONCAT('Post/', TO_STRING(@post_id)) reply_of_post "
            "FOR p IN 1..1 OUTBOUND c comment_has_creator "
            "SORT c.creationDate DESC "
            'RETURN { comment_id: c.id, content: c.content == "" ? null : c.content, '
            "creation_date: c.creationDate, first_name: p.firstName, last_name: p.lastName }"
        ),
    ),
}
