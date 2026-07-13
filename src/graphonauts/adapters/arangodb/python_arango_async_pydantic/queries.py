"""ArangoDB pydantic-OGM native bindings for the canonical catalog.

Each entry is a Python callable rather than a raw AQL string: the callable
runs the same AQL the raw ``python_arango_async`` adapter issues, then
hydrates every returned row through a query-specific ``pydantic`` model
defined in ``models.py`` before dumping it back to a plain dict. The cost
of ``model_validate`` + ``model_dump`` is the OGM tax this adapter measures
against the raw baseline.

The AQL strings are copied verbatim from the raw sibling
(``adapters/arangodb/python_arango_async/queries.py``), which is the
verified-equal reconciliation of the 28-query catalogue against the
Postgres/Neo4j reference -- only the Python-side hydration differs here.
Because the OGM's ``pydantic`` layer *is* per-row hydration (there is no
query-builder DSL), running the sibling's AQL and validating each row is
already the maximal OGM-layer coverage for this adapter, so every one of the
28 queries follows the same execute-then-hydrate shape.

Temporal storage / comparison. The loader stores every timestamp as an
ISO-8601 string (ArangoDB has no native date type); the reconciled queries
return those columns untouched and ``base/compare.py`` folds the ISO strings
onto epoch-milliseconds to match Neo4j's ``.epochMillis``. Where a temporal
*filter* needs true-instant semantics (Q-A4's inclusive end, Q-G2's strict
``joinDate`` bound, Q-G8's one-day window) both sides are wrapped in
``DATE_TIMESTAMP``, exactly as the sibling does; Q-S3's day-aligned range
compares the raw index-friendly strings.

Empty ``content`` is coalesced ``"" -> null`` in-query (image-only posts,
empty comments) so the null-vs-empty-body convention lines up with the
reference; the corresponding model fields are therefore ``str | None``.
"""

from typing import Any, cast

from graphonauts.adapters.arangodb.python_arango_async_pydantic.models import (
    CommentReply,
    ForumMemberCount,
    ForumPostCount,
    FriendEdge,
    FriendMessage,
    FriendOfFriendTag,
    Person,
    PersonBrowser,
    PersonCount,
    PersonCountryCount,
    PersonEmail,
    PersonFirstName,
    PersonFriendCount,
    PersonLocationIP,
    PersonLookup,
    PersonMaxCreationDate,
    PersonNeighbor,
    PersonPostCount,
    PersonRange,
    PlaceHierarchy,
    PostCreatorTag,
    PostRange,
    ShortestPath,
    TagUsage,
)
from graphonauts.base.queries import NativeQuery

# --- AQL, copied verbatim from the verified raw ``python_arango_async`` sibling ---

_Q_S1_AQL = (
    "FOR p IN Person FILTER p._key == TO_STRING(@person_id) "
    "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName, "
    "birthday: p.birthday, creation_date: p.creationDate }"
)

_Q_S2_AQL = (
    "FOR p IN Person FILTER p.firstName == @first_name "
    "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName }"
)

_Q_S3_AQL = (
    "FOR p IN Post "
    "FILTER p.creationDate >= @start_date AND p.creationDate < @end_date "
    'RETURN { id: p.id, creation_date: p.creationDate, content: p.content == "" ? null : p.content }'
)

_Q_S4_AQL = (
    "FOR p IN Person FILTER STARTS_WITH(p.locationIP, @ip_prefix) RETURN { id: p.id, location_ip: p.locationIP }"
)

_Q_S5_AQL = (
    "FOR p IN Person SORT p.creationDate DESC LIMIT @offset, @limit RETURN { id: p.id, creation_date: p.creationDate }"
)

_Q_S6_AQL = (
    "FOR p IN Person "
    "FILTER LENGTH(p.email[* FILTER STARTS_WITH(CURRENT, @email_prefix)]) > 0 "
    "RETURN { id: p.id, email: FIRST(p.email[* FILTER STARTS_WITH(CURRENT, @email_prefix)]) }"
)

_Q_M1_AQL = "FOR p IN Person SORT p.creationDate DESC LIMIT @limit RETURN { id: p.id, creation_date: p.creationDate }"

_Q_M2_AQL = "FOR p IN Person SORT p.firstName LIMIT @limit RETURN { id: p.id, first_name: p.firstName }"

_Q_M3_AQL = "FOR p IN Person RETURN DISTINCT { browser_used: p.browserUsed }"

_Q_A1_AQL = "RETURN { count: LENGTH(Person) }"

_Q_A2_AQL = "FOR p IN Person COLLECT AGGREGATE m = MAX(p.creationDate) RETURN { max_creation_date: m }"

_Q_A3_AQL = (
    "FOR p IN Person "
    "FOR city IN OUTBOUND p person_is_located_in "
    "FOR country IN OUTBOUND city place_is_part_of "
    "COLLECT cn = country.name WITH COUNT INTO pc "
    "RETURN { country_name: cn, person_count: pc }"
)

_Q_A4_AQL = (
    "FOR post IN Post "
    "FILTER DATE_TIMESTAMP(post.creationDate) >= DATE_TIMESTAMP(@start_date) "
    "AND DATE_TIMESTAMP(post.creationDate) <= DATE_TIMESTAMP(@end_date) "
    "FOR person IN OUTBOUND post post_has_creator "
    "COLLECT pid = person.id WITH COUNT INTO pc "
    "SORT pc DESC LIMIT @limit "
    "RETURN { person_id: pid, post_count: pc }"
)

_Q_A5_AQL = (
    "FOR f IN Forum "
    "LET member_count = LENGTH(FOR p IN 1..1 OUTBOUND f has_member RETURN 1) "
    "SORT member_count DESC, f.id ASC LIMIT @limit "
    "RETURN { id: f.id, title: f.title, member_count: member_count }"
)

_Q_A6_AQL = (
    "FOR t IN Tag "
    "LET pc = LENGTH(FOR v IN 1..1 INBOUND t post_has_tag RETURN 1) "
    "LET cc = LENGTH(FOR v IN 1..1 INBOUND t comment_has_tag RETURN 1) "
    "SORT (pc + cc) DESC, t.id ASC LIMIT @limit "
    "RETURN { id: t.id, name: t.name, usage_count: pc + cc }"
)

_Q_A7_AQL = (
    "FOR p IN Person "
    "LET friend_count = LENGTH(FOR f IN 1..1 OUTBOUND p knows RETURN 1) "
    "FILTER friend_count > @threshold "
    "SORT friend_count DESC "
    "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName, friend_count: friend_count }"
)

_Q_T1_AQL = (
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
)

_Q_T2_AQL = (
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
)

_Q_T3_AQL = (
    "FOR p IN Person "
    "FILTER LENGTH(FOR f IN 1..1 OUTBOUND p knows RETURN 1) == 0 "
    "RETURN { id: p.id, first_name: p.firstName, last_name: p.lastName }"
)

_Q_G1_AQL = (
    "LET messages = ("
    "FOR f IN 1..1 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) knows "
    "FOR m IN 1..1 INBOUND f._id post_has_creator, comment_has_creator "
    "RETURN { friend_id: f.id, content_id: m.id, content: m.content, creation_date: m.creationDate }"
    ") "
    "FOR m IN messages "
    "SORT m.creation_date DESC, m.content_id DESC LIMIT @limit "
    'RETURN { friend_id: m.friend_id, content_id: m.content_id, content: m.content == "" ? null : m.content }'
)

_Q_G2_AQL = (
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
)

_Q_G3_AQL = (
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
)

_Q_G4_AQL = (
    "FOR p2 IN 1..1 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) knows "
    "FOR p3 IN 1..1 OUTBOUND p2 knows "
    "FILTER p3.id != @person_id "
    "FOR t IN 1..1 OUTBOUND CONCAT('Person/', TO_STRING(@person_id)) has_interest "
    "FOR t3 IN 1..1 OUTBOUND p3 has_interest "
    "FILTER t3._id == t._id "
    "RETURN DISTINCT { id: p3.id, first_name: p3.firstName, last_name: p3.lastName, shared_tag: t.name }"
)

_Q_G5_AQL = (
    "FOR a, e, p IN 0..10 OUTBOUND CONCAT('Place/', TO_STRING(@place_id)) place_is_part_of "
    "FILTER LENGTH(p.edges) <= @max_depth "
    "SORT LENGTH(p.edges) "
    "RETURN { id: a.id, name: a.name, type: a.type, depth: LENGTH(p.edges) }"
)

_Q_G6_AQL = (
    "FOR f IN Forum "
    "LET member_count = LENGTH(FOR p IN 1..1 OUTBOUND f has_member RETURN 1) "
    "SORT member_count DESC "
    "RETURN { id: f.id, title: f.title, member_count: member_count }"
)

_Q_G7_AQL = (
    "FOR e IN knows "
    "FILTER e._from == CONCAT('Person/', TO_STRING(@person_id)) "
    "LET p2 = DOCUMENT(e._to) "
    "RETURN { id: p2.id, first_name: p2.firstName, last_name: p2.lastName, "
    "friendship_date: e.creationDate }"
)

_Q_G8_AQL = (
    "FOR po IN Post "
    "FILTER DATE_TIMESTAMP(po.creationDate) >= DATE_TIMESTAMP(@start_date) "
    "AND DATE_TIMESTAMP(po.creationDate) < DATE_TIMESTAMP(@end_date) "
    "FOR p IN 1..1 OUTBOUND po post_has_creator "
    "FOR t IN 1..1 OUTBOUND po post_has_tag "
    'RETURN { id: po.id, content: po.content == "" ? null : po.content, '
    "first_name: p.firstName, last_name: p.lastName, name: t.name }"
)

_Q_G9_AQL = (
    "FOR c IN 1..1 INBOUND CONCAT('Post/', TO_STRING(@post_id)) reply_of_post "
    "FOR p IN 1..1 OUTBOUND c comment_has_creator "
    "SORT c.creationDate DESC "
    'RETURN { comment_id: c.id, content: c.content == "" ? null : c.content, '
    "creation_date: c.creationDate, first_name: p.firstName, last_name: p.lastName }"
)


async def _run(client: Any, model: Any, aql: str, bind: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Execute ``aql`` and hydrate each returned document through ``model``.

    The single execute-then-hydrate wrapper every callable routes through:
    it runs the sibling's AQL via the raw driver's ``aql.execute`` surface,
    validates each row with ``model.model_validate`` (the OGM tax), and dumps
    it back to a plain dict for the runner.
    """
    if client.db is None:
        await client.aconnect()
    cursor = await client.db.aql.execute(aql, bind_vars=bind or {})
    return cast(list[dict[str, Any]], [model.model_validate(doc).model_dump() async for doc in cursor])


async def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-S1 -- indexed point lookup; hydrates the 5-column projection via PersonLookup."""
    return await _run(client, PersonLookup, _Q_S1_AQL, {"person_id": person_id})


async def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:
    """Q-S2 -- non-indexed firstName scan; per-row Person hydration is the OGM tax."""
    return await _run(client, Person, _Q_S2_AQL, {"first_name": first_name})


async def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed Post.creationDate range with coalesced content, hydrated via PostRange."""
    return await _run(client, PostRange, _Q_S3_AQL, {"start_date": start_date, "end_date": end_date})


async def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:
    """Q-S4 -- non-indexed locationIP prefix scan; per-row PersonLocationIP hydration."""
    return await _run(client, PersonLocationIP, _Q_S4_AQL, {"ip_prefix": ip_prefix})


async def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:
    """Q-S5 -- indexed creationDate sort + pagination, hydrated via PersonRange."""
    return await _run(client, PersonRange, _Q_S5_AQL, {"offset": offset, "limit": limit})


async def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed email-array prefix scan, hydrated via PersonEmail."""
    return await _run(client, PersonEmail, _Q_S6_AQL, {"email_prefix": email_prefix})


async def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M1 -- indexed top-N by creationDate, hydrated via PersonRange."""
    return await _run(client, PersonRange, _Q_M1_AQL, {"limit": limit})


async def _q_m2(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M2 -- non-indexed top-N by firstName, hydrated via PersonFirstName."""
    return await _run(client, PersonFirstName, _Q_M2_AQL, {"limit": limit})


async def _q_m3(client: Any) -> list[dict[str, Any]]:
    """Q-M3 -- DISTINCT browserUsed, hydrated via PersonBrowser."""
    return await _run(client, PersonBrowser, _Q_M3_AQL)


async def _q_a1(client: Any) -> list[dict[str, Any]]:
    """Q-A1 -- COUNT of Person, hydrated via PersonCount."""
    return await _run(client, PersonCount, _Q_A1_AQL)


async def _q_a2(client: Any) -> list[dict[str, Any]]:
    """Q-A2 -- MAX(creationDate), hydrated via PersonMaxCreationDate."""
    return await _run(client, PersonMaxCreationDate, _Q_A2_AQL)


async def _q_a3(client: Any) -> list[dict[str, Any]]:
    """Q-A3 -- persons per country over two edge hops, hydrated via PersonCountryCount."""
    return await _run(client, PersonCountryCount, _Q_A3_AQL)


async def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in range, hydrated via PersonPostCount."""
    return await _run(client, PersonPostCount, _Q_A4_AQL, {"start_date": start_date, "end_date": end_date, "limit": limit})


async def _q_a5(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A5 -- top forums by member count, hydrated via ForumMemberCount."""
    return await _run(client, ForumMemberCount, _Q_A5_AQL, {"limit": limit})


async def _q_a6(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A6 -- most-used tags across posts + comments, hydrated via TagUsage."""
    return await _run(client, TagUsage, _Q_A6_AQL, {"limit": limit})


async def _q_a7(client: Any, *, threshold: int) -> list[dict[str, Any]]:
    """Q-A7 -- persons with more than N friends / HAVING, hydrated via PersonFriendCount."""
    return await _run(client, PersonFriendCount, _Q_A7_AQL, {"threshold": threshold})


async def _q_t1(client: Any, *, person_a_id: int, person_b_id: int) -> list[dict[str, Any]]:
    """Q-T1 -- common out-neighbours (INTERSECT), hydrated via PersonNeighbor."""
    return await _run(client, PersonNeighbor, _Q_T1_AQL, {"person_a_id": person_a_id, "person_b_id": person_b_id})


async def _q_t2(client: Any, *, forum_id: int) -> list[dict[str, Any]]:
    """Q-T2 -- persons who created OR liked a post in a forum (UNION), hydrated via PersonNeighbor."""
    return await _run(client, PersonNeighbor, _Q_T2_AQL, {"forum_id": forum_id})


async def _q_t3(client: Any) -> list[dict[str, Any]]:
    """Q-T3 -- persons with no outgoing KNOWS (NOT EXISTS), hydrated via PersonNeighbor."""
    return await _run(client, PersonNeighbor, _Q_T3_AQL)


async def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:
    """Q-G1 -- friends' recent messages (IS-2), hydrated via FriendMessage."""
    return await _run(client, FriendMessage, _Q_G1_AQL, {"person_id": person_id, "limit": limit})


async def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:
    """Q-G2 -- FoF forums joined after a date + post counts (IC-5), hydrated via ForumPostCount."""
    return await _run(client, ForumPostCount, _Q_G2_AQL, {"person_id": person_id, "join_date": join_date})


async def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:
    """Q-G3 -- directed shortest path on KNOWS, hydrated via ShortestPath."""
    return await _run(client, ShortestPath, _Q_G3_AQL, {"source_id": source_id, "target_id": target_id})


async def _q_g4(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G4 -- friends-of-friends sharing a tag (IC-10), hydrated via FriendOfFriendTag."""
    return await _run(client, FriendOfFriendTag, _Q_G4_AQL, {"person_id": person_id})


async def _q_g5(client: Any, *, place_id: int, max_depth: int) -> list[dict[str, Any]]:
    """Q-G5 -- recursive place hierarchy walk, hydrated via PlaceHierarchy."""
    return await _run(client, PlaceHierarchy, _Q_G5_AQL, {"place_id": place_id, "max_depth": max_depth})


async def _q_g6(client: Any) -> list[dict[str, Any]]:
    """Q-G6 -- every forum with member count incl. empty (outer join), hydrated via ForumMemberCount."""
    return await _run(client, ForumMemberCount, _Q_G6_AQL)


async def _q_g7(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G7 -- direct friends of a person / 1-hop KNOWS, hydrated via FriendEdge."""
    return await _run(client, FriendEdge, _Q_G7_AQL, {"person_id": person_id})


async def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-G8 -- posts with creator and tags in a one-day window, hydrated via PostCreatorTag."""
    return await _run(client, PostCreatorTag, _Q_G8_AQL, {"start_date": start_date, "end_date": end_date})


async def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:
    """Q-G9 -- comments replying to a post, hydrated via CommentReply."""
    return await _run(client, CommentReply, _Q_G9_AQL, {"post_id": post_id})


QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(canonical_id="Q-S1", query=_q_s1),
    "Q-S2": NativeQuery(canonical_id="Q-S2", query=_q_s2),
    "Q-S3": NativeQuery(canonical_id="Q-S3", query=_q_s3),
    "Q-S4": NativeQuery(canonical_id="Q-S4", query=_q_s4),
    "Q-S5": NativeQuery(canonical_id="Q-S5", query=_q_s5),
    "Q-S6": NativeQuery(canonical_id="Q-S6", query=_q_s6),
    "Q-M1": NativeQuery(canonical_id="Q-M1", query=_q_m1),
    "Q-M2": NativeQuery(canonical_id="Q-M2", query=_q_m2),
    "Q-M3": NativeQuery(canonical_id="Q-M3", query=_q_m3),
    "Q-A1": NativeQuery(canonical_id="Q-A1", query=_q_a1),
    "Q-A2": NativeQuery(canonical_id="Q-A2", query=_q_a2),
    "Q-A3": NativeQuery(canonical_id="Q-A3", query=_q_a3),
    "Q-A4": NativeQuery(canonical_id="Q-A4", query=_q_a4),
    "Q-A5": NativeQuery(canonical_id="Q-A5", query=_q_a5),
    "Q-A6": NativeQuery(canonical_id="Q-A6", query=_q_a6),
    "Q-A7": NativeQuery(canonical_id="Q-A7", query=_q_a7),
    "Q-T1": NativeQuery(canonical_id="Q-T1", query=_q_t1),
    "Q-T2": NativeQuery(canonical_id="Q-T2", query=_q_t2),
    "Q-T3": NativeQuery(canonical_id="Q-T3", query=_q_t3),
    "Q-G1": NativeQuery(canonical_id="Q-G1", query=_q_g1),
    "Q-G2": NativeQuery(canonical_id="Q-G2", query=_q_g2),
    "Q-G3": NativeQuery(canonical_id="Q-G3", query=_q_g3),
    "Q-G4": NativeQuery(canonical_id="Q-G4", query=_q_g4),
    "Q-G5": NativeQuery(canonical_id="Q-G5", query=_q_g5),
    "Q-G6": NativeQuery(canonical_id="Q-G6", query=_q_g6),
    "Q-G7": NativeQuery(canonical_id="Q-G7", query=_q_g7),
    "Q-G8": NativeQuery(canonical_id="Q-G8", query=_q_g8),
    "Q-G9": NativeQuery(canonical_id="Q-G9", query=_q_g9),
}
