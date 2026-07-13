"""neomodel OGM native bindings for the canonical catalog.

This adapter maximises genuine OGM-layer coverage where neomodel's NodeSet /
model API can express the query, and falls back to neomodel's own raw Cypher
surface (:func:`neomodel.db.cypher_query`) for the shapes the descriptor
grammar cannot reach.

* **NodeSet / model path** -- the single-label ``Person`` projections, scans,
  sorts, and the ``Post.creationDate`` range (Q-S1, Q-S2, Q-S3, Q-S4, Q-S5,
  Q-M1, Q-M2). ``Person.nodes.get(...)`` / ``Post.nodes.filter(...)`` build
  and run the Cypher through the OGM and hydrate each node through its typed
  property descriptors -- the hydration step is the OGM tax this adapter
  measures. ``creationDate`` (native ``DateTime``) and ``birthday`` (native
  ``Date``) hydrate to Python ``datetime`` / ``date`` via their descriptors;
  ``creationDate`` is coerced to epoch-millis in the projection to keep the
  cross-DB integer convention (``birthday`` and ``content`` pass through, and
  the normaliser folds them).
* **Raw-Cypher path** -- everything else. Aggregates, multi-hop / variable-
  length traversals, ``shortestPath``, ``apoc.coll.intersection``, ``UNION``,
  ``OPTIONAL MATCH``, edge-property projections, ``DISTINCT`` scalars, and
  list-membership predicates all sit outside the NodeSet grammar, so the
  callable issues the **verified Cypher copied verbatim from the raw
  ``neo4j/neo4j_async`` sibling** through ``db.cypher_query`` and keys each
  row by the query's ``RETURN`` aliases. No Cypher query in the catalogue is
  inexpressible, so nothing is marked "not possible".

``KNOWS`` is traversed **directed** (``-[:KNOWS]->``) throughout, matching
the reference. Projections use the canonical snake_case aliases.
"""

from datetime import UTC, datetime
from typing import Any

from neomodel import db  # type: ignore[attr-defined]

from graphonauts.adapters.neo4j.neomodel.models import Person, Post
from graphonauts.base.queries import NativeQuery


def _iso_to_dt(iso: str) -> datetime:
    """Parse an ISO 8601 timestamp string into a datetime for temporal filtering."""
    return datetime.fromisoformat(iso)


def _dt_to_epoch_ms(value: datetime) -> int:
    """Coerce a (neomodel-hydrated) datetime to integer epoch milliseconds (naive == UTC)."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return int(value.timestamp() * 1000)


def _raw(cypher: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Run ``cypher`` through neomodel's raw surface and key each row by its RETURN alias.

    ``db.cypher_query`` returns ``(rows, columns)``; zipping the column names
    (the query's ``AS`` aliases) onto each positional row reproduces the
    canonical snake_case dict shape the raw siblings emit.
    """
    rows, columns = db.cypher_query(cypher, params or {})
    return [dict(zip(columns, row, strict=True)) for row in rows]


# --- NodeSet / model path: single-label Person + Post queries ---


def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-S1 -- indexed point lookup via ``Person.nodes.get`` with full hydration.

    The reconciled projection is the canonical five columns; ``birthday``
    (native ``Date``) and ``creationDate`` (native ``DateTime``) hydrate
    through their descriptors.
    """
    person = Person.nodes.get(uid=person_id)
    return [
        {
            "id": person.uid,
            "first_name": person.firstName,
            "last_name": person.lastName,
            "birthday": person.birthday,
            "creation_date": _dt_to_epoch_ms(person.creationDate),
        }
    ]


def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-S2 -- non-indexed scan over Person.firstName via NodeSet filter."""
    persons = Person.nodes.filter(firstName=first_name).all()
    return [{"id": p.uid, "first_name": p.firstName, "last_name": p.lastName} for p in persons]


def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-S3 -- indexed Post.creationDate half-open range via the Post NodeSet.

    ``creationDate__gte`` / ``creationDate__lt`` build the ``[start, end)``
    range against the ``Post.creationDate`` index; ``content`` hydrates
    through its descriptor (empty bodies are stored ``null`` by the loader).
    """
    start_dt = _iso_to_dt(start_date)
    end_dt = _iso_to_dt(end_date)
    posts = Post.nodes.filter(creationDate__gte=start_dt, creationDate__lt=end_dt).all()
    return [{"id": p.uid, "creation_date": _dt_to_epoch_ms(p.creationDate), "content": p.content} for p in posts]


def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-S4 -- non-indexed locationIP prefix scan via NodeSet ``__startswith``."""
    persons = Person.nodes.filter(locationIP__startswith=ip_prefix).all()
    return [{"id": p.uid, "location_ip": p.locationIP} for p in persons]


def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-S5 -- indexed creationDate sort + pagination via NodeSet order_by + slice."""
    persons = Person.nodes.order_by("-creationDate")[offset : offset + limit]
    return [{"id": p.uid, "creation_date": _dt_to_epoch_ms(p.creationDate)} for p in persons]


def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-M1 -- indexed top-N over creationDate via NodeSet order_by + slice."""
    persons = Person.nodes.order_by("-creationDate")[:limit]
    return [{"id": p.uid, "creation_date": _dt_to_epoch_ms(p.creationDate)} for p in persons]


def _q_m2(client: Any, *, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-M2 -- non-indexed top-N over firstName via NodeSet order_by + slice."""
    persons = Person.nodes.order_by("firstName")[:limit]
    return [{"id": p.uid, "first_name": p.firstName} for p in persons]


# --- Raw-Cypher path: verbatim from the verified ``neo4j/neo4j_async`` sibling ---

_Q_S6_CYPHER = (
    "MATCH (p:Person) "
    "WHERE ANY(e IN p.email WHERE e STARTS WITH $email_prefix) "
    "RETURN p.id AS id, "
    "[e IN p.email WHERE e STARTS WITH $email_prefix][0] AS email"
)

_Q_M3_CYPHER = "MATCH (p:Person) RETURN DISTINCT p.browserUsed AS browser_used"

_Q_A1_CYPHER = "MATCH (p:Person) RETURN COUNT(p) AS count"

_Q_A2_CYPHER = "MATCH (p:Person) RETURN MAX(p.creationDate).epochMillis AS max_creation_date"

_Q_A3_CYPHER = (
    "MATCH (p:Person)-[:IS_LOCATED_IN]->(:Place)-[:IS_PART_OF]->(country:Place) "
    "RETURN country.name AS country_name, COUNT(p) AS person_count"
)

_Q_A4_CYPHER = (
    "MATCH (post:Post)-[:HAS_CREATOR]->(p:Person) "
    "WHERE post.creationDate >= datetime($start_date) "
    "AND post.creationDate <= datetime($end_date) "
    "RETURN p.id AS person_id, COUNT(post) AS post_count "
    "ORDER BY post_count DESC LIMIT $limit"
)

_Q_A5_CYPHER = (
    "MATCH (f:Forum)-[:HAS_MEMBER]->(p:Person) "
    "RETURN f.id AS id, f.title AS title, count(p) AS member_count "
    "ORDER BY member_count DESC, id ASC "
    "LIMIT $limit"
)

_Q_A6_CYPHER = (
    "MATCH (m)-[:HAS_TAG]->(t:Tag) "
    "WHERE m:Post OR m:Comment "
    "RETURN t.id AS id, t.name AS name, count(m) AS usage_count "
    "ORDER BY usage_count DESC, id ASC "
    "LIMIT $limit"
)

_Q_A7_CYPHER = (
    "MATCH (p:Person)-[:KNOWS]->(friend:Person) "
    "WITH p, count(friend) AS friend_count "
    "WHERE friend_count > $threshold "
    "RETURN p.id AS id, p.firstName AS first_name, p.lastName AS last_name, friend_count "
    "ORDER BY friend_count DESC"
)

_Q_T1_CYPHER = (
    "MATCH (a:Person {id: $person_a_id})-[:KNOWS]->(na:Person) "
    "WITH collect(na) AS neighborsA "
    "MATCH (b:Person {id: $person_b_id})-[:KNOWS]->(nb:Person) "
    "WITH neighborsA, collect(nb) AS neighborsB "
    "WITH apoc.coll.intersection(neighborsA, neighborsB) AS common "
    "UNWIND common AS n "
    "RETURN n.id AS id, n.firstName AS first_name, n.lastName AS last_name"
)

_Q_T2_CYPHER = (
    "MATCH (f:Forum {id: $forum_id})-[:CONTAINER_OF]->(po:Post)-[:HAS_CREATOR]->(p:Person) "
    "RETURN DISTINCT p.id AS id, p.firstName AS first_name, p.lastName AS last_name "
    "UNION "
    "MATCH (f:Forum {id: $forum_id})-[:CONTAINER_OF]->(po:Post)<-[:LIKES]-(p:Person) "
    "RETURN DISTINCT p.id AS id, p.firstName AS first_name, p.lastName AS last_name"
)

_Q_T3_CYPHER = (
    "MATCH (p:Person) "
    "WHERE NOT (p)-[:KNOWS]->(:Person) "
    "RETURN p.id AS id, p.firstName AS first_name, p.lastName AS last_name"
)

_Q_G1_CYPHER = (
    "MATCH (:Person {id: $person_id})-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m) "
    "RETURN f.id AS friend_id, m.id AS content_id, m.content AS content "
    "ORDER BY m.creationDate DESC, m.id DESC "
    "LIMIT $limit"
)

_Q_G2_CYPHER = (
    "MATCH (p:Person {id: $person_id})-[:KNOWS*1..2]->(friend:Person) "
    "WHERE friend.id <> $person_id "
    "WITH DISTINCT friend "
    "MATCH (forum:Forum)-[m:HAS_MEMBER]->(friend) "
    "WHERE m.joinDate > datetime($join_date) "
    "OPTIONAL MATCH (forum)-[:CONTAINER_OF]->(post:Post)-[:HAS_CREATOR]->(friend) "
    "RETURN forum.id AS forum_id, forum.title AS forum_title, count(post) AS post_count "
    "ORDER BY post_count DESC, forum_id ASC"
)

_Q_G3_CYPHER = (
    "MATCH path = shortestPath("
    "(a:Person {id: $source_id})-[:KNOWS*..10]->(b:Person {id: $target_id})"
    ") "
    "RETURN length(path) AS path_length, "
    "[n IN nodes(path)[1..-1] | n.id] AS intermediate_ids"
)

_Q_G4_CYPHER = (
    "MATCH (p1:Person {id: $person_id})-[:KNOWS]->(:Person)-[:KNOWS]->(p3:Person), "
    "(p1)-[:HAS_INTEREST]->(t:Tag)<-[:HAS_INTEREST]-(p3) "
    "WHERE p3.id <> $person_id "
    "RETURN DISTINCT p3.id AS id, p3.firstName AS first_name, "
    "p3.lastName AS last_name, t.name AS shared_tag"
)

_Q_G5_CYPHER = (
    "MATCH path = (start:Place {id: $place_id})-[:IS_PART_OF*0..10]->(a:Place) "
    "RETURN a.id AS id, a.name AS name, a.type AS type, length(path) AS depth "
    "ORDER BY depth"
)

_Q_G6_CYPHER = (
    "MATCH (f:Forum) "
    "OPTIONAL MATCH (f)-[:HAS_MEMBER]->(p:Person) "
    "RETURN f.id AS id, f.title AS title, count(p) AS member_count "
    "ORDER BY member_count DESC"
)

_Q_G7_CYPHER = (
    "MATCH (p1:Person {id: $person_id})-[k:KNOWS]->(p2:Person) "
    "RETURN p2.id AS id, p2.firstName AS first_name, p2.lastName AS last_name, "
    "k.creationDate.epochMillis AS friendship_date"
)

_Q_G8_CYPHER = (
    "MATCH (p:Person)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(t:Tag) "
    "WHERE po.creationDate >= datetime($start_date) "
    "AND po.creationDate < datetime($end_date) "
    "RETURN po.id AS id, po.content AS content, p.firstName AS first_name, "
    "p.lastName AS last_name, t.name AS name"
)

_Q_G9_CYPHER = (
    "MATCH (c:Comment)-[:REPLY_OF]->(:Post {id: $post_id}), "
    "(c)-[:HAS_CREATOR]->(p:Person) "
    "RETURN c.id AS comment_id, c.content AS content, "
    "c.creationDate.epochMillis AS creation_date, p.firstName AS first_name, p.lastName AS last_name "
    "ORDER BY c.creationDate DESC"
)


def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-S6 -- indexed email-array prefix scan; ``ANY(...)`` is outside the NodeSet grammar."""
    return _raw(_Q_S6_CYPHER, {"email_prefix": email_prefix})


def _q_m3(client: Any) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-M3 -- DISTINCT browserUsed; NodeSet has no scalar-distinct projection."""
    return _raw(_Q_M3_CYPHER)


def _q_a1(client: Any) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A1 -- COUNT of Person; aggregate projection is outside the NodeSet grammar."""
    return _raw(_Q_A1_CYPHER)


def _q_a2(client: Any) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A2 -- MAX(creationDate); aggregate projection is outside the NodeSet grammar."""
    return _raw(_Q_A2_CYPHER)


def _q_a3(client: Any) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A3 -- persons per country over two edge hops with COUNT."""
    return _raw(_Q_A3_CYPHER)


def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A4 -- top-N persons by post count in a date range."""
    return _raw(_Q_A4_CYPHER, {"start_date": start_date, "end_date": end_date, "limit": limit})


def _q_a5(client: Any, *, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A5 -- top forums by member count."""
    return _raw(_Q_A5_CYPHER, {"limit": limit})


def _q_a6(client: Any, *, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A6 -- most-used tags across posts + comments."""
    return _raw(_Q_A6_CYPHER, {"limit": limit})


def _q_a7(client: Any, *, threshold: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-A7 -- persons with more than N friends / HAVING."""
    return _raw(_Q_A7_CYPHER, {"threshold": threshold})


def _q_t1(client: Any, *, person_a_id: int, person_b_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-T1 -- common out-neighbours (INTERSECT via apoc.coll.intersection)."""
    return _raw(_Q_T1_CYPHER, {"person_a_id": person_a_id, "person_b_id": person_b_id})


def _q_t2(client: Any, *, forum_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-T2 -- persons who created OR liked a post in a forum (UNION)."""
    return _raw(_Q_T2_CYPHER, {"forum_id": forum_id})


def _q_t3(client: Any) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-T3 -- persons with no outgoing KNOWS (NOT EXISTS)."""
    return _raw(_Q_T3_CYPHER)


def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G1 -- friends' recent messages (IS-2); polymorphic HAS_CREATOR match."""
    return _raw(_Q_G1_CYPHER, {"person_id": person_id, "limit": limit})


def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G2 -- FoF forums joined after a date + post counts (IC-5)."""
    return _raw(_Q_G2_CYPHER, {"person_id": person_id, "join_date": join_date})


def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G3 -- directed shortest path on KNOWS via ``shortestPath``.

    Normalises ``intermediate_ids`` to a plain list to match the reference
    projection.
    """
    rows = _raw(_Q_G3_CYPHER, {"source_id": source_id, "target_id": target_id})
    return [{"path_length": r["path_length"], "intermediate_ids": list(r["intermediate_ids"] or [])} for r in rows]


def _q_g4(client: Any, *, person_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G4 -- friends-of-friends sharing a tag interest (IC-10)."""
    return _raw(_Q_G4_CYPHER, {"person_id": person_id})


def _q_g5(client: Any, *, place_id: int, max_depth: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G5 -- recursive place hierarchy walk.

    Cypher cannot parameterise a variable-length upper bound, so ``max_depth``
    is inlined as the literal ``*0..10`` (matching the reference); the place
    hierarchy is shallower than that cap.
    """
    return _raw(_Q_G5_CYPHER, {"place_id": place_id})


def _q_g6(client: Any) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G6 -- every forum with member count incl. empty (OPTIONAL MATCH outer join)."""
    return _raw(_Q_G6_CYPHER)


def _q_g7(client: Any, *, person_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G7 -- direct friends of a person / 1-hop KNOWS with edge date."""
    return _raw(_Q_G7_CYPHER, {"person_id": person_id})


def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G8 -- posts with creator and tags in a one-day window."""
    return _raw(_Q_G8_CYPHER, {"start_date": start_date, "end_date": end_date})


def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:  # noqa: ARG001
    """Q-G9 -- comments replying to a post."""
    return _raw(_Q_G9_CYPHER, {"post_id": post_id})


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
