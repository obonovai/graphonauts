"""NebulaGraph native-syntax bindings (nGQL via nebula3-python wrapped as async).

The nGQL strings and callable shapes are deliberately identical to
``adapters/nebulagraph/nebula3_sync/queries.py``: the sync-vs-wrapped-async
comparison the project is set up to measure must run against the same nGQL so
any benchmark delta is attributable to the wrapping cost, not to query phrasing.
The two files differ only in call mechanics -- ``await client.afetch(...)`` here
versus ``client.fetch(...)`` in the native-sync sibling.

Three engine-shaped conventions run through every callable:

* **Ids live in the VID, not a property.** The schema stores each LDBC entity
  under a prefixed VID (``person_<id>``, ``post_<id>``, ...) and carries no
  ``id`` column on the tag. The canonical integer id is therefore recovered
  from ``id(vertex)`` / ``id($$)`` by stripping the prefix (:func:`_vid_to_int`),
  never from ``properties($$).id``.

* **Temporals are native ``DATETIME`` / ``DATE``.** The loader stores
  offset-stripped UTC wall-clock into real temporal columns, and the client's
  value-unwrap hands back timezone-aware ``datetime`` / ``date`` objects. The
  callables project those columns verbatim; the comparison layer folds them to
  epoch-milliseconds, matching every other engine. Range predicates inline
  offset-stripped ``datetime("...")`` literals (:func:`_dt_literal`) because an
  offset-bearing literal is rejected as ``BAD_DATA``.

* **``LOOKUP`` needs an indexed predicate.** NebulaGraph's distributed engine
  refuses a bare tag scan, so full-tag enumeration rides an always-true
  ``creationDate >= <epoch floor>`` sentinel (:data:`_DT_MIN`) that the
  ``*_creationdate_idx`` indexes serve; every stored timestamp is well after
  the floor so the sentinel rejects nothing.

Set-valued and heavily-fanned queries (Q-G2, Q-G6, Q-T3, ...) split into
smaller nGQL stages with the cross-stage join computed client-side over result
dicts. A single mega-pipeline compounds fan-out through graphd's pipe buffer
and crashes the process at SF1; the split keeps each stage's intermediate small.

KNOWS is stored one-directionally (matching the reference engines), so every
friendship traversal is a plain outbound ``GO ... OVER KNOWS`` -- never
``REVERSELY`` for the KNOWS hop and never ``BIDIRECT``.
"""

import json
import re
from datetime import datetime
from typing import Any, cast

from graphonauts.base.queries import NativeQuery

# Sentinel lower bound that makes ``LOOKUP ON <tag>`` legal: the distributed
# engine requires an indexed predicate, and every LDBC ``creationDate`` sits
# well after the Unix epoch, so ``>= _DT_MIN`` enumerates the whole tag via the
# ``*_creationdate_idx`` index without rejecting a single row.
_DT_MIN = 'datetime("1970-01-01T00:00:00")'


def _vid_to_int(vid: str) -> int:
    """Recover the canonical LDBC integer id from a prefixed VID.

    Every VID is ``<entity-prefix>_<ldbc-id>`` (``person_933``, ``post_2748...``);
    the id is the suffix after the first underscore. LDBC ids never contain an
    underscore, so a single split is unambiguous across all entity types.
    """
    return int(vid.split("_", 1)[1])


def _dt_literal(iso: str) -> str:
    """Render a catalogue ISO timestamp as an offset-stripped nGQL ``datetime`` literal.

    The stored ``DATETIME`` columns are timezone-naive UTC wall-clock -- the
    loader strips the archive's ``+0000`` before ingest and every container runs
    ``TZ=UTC``. A predicate literal must match that shape: ``datetime("...")``
    with no offset. Passing an offset-bearing literal raises ``BAD_DATA``.
    """
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return f'datetime("{dt.strftime("%Y-%m-%dT%H:%M:%S")}")'


# ---------------------------------------------------------------------------
# Category A: indexed access
# ---------------------------------------------------------------------------


async def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-S1 -- VID point lookup by ``person_<id>``.

    The Person tag carries no ``id`` column, so the canonical integer id is the
    input parameter reinjected onto the row; ``birthday`` and ``creationDate``
    project as native ``date`` / ``datetime`` for the comparison layer to fold.
    """
    vid = f"person_{int(person_id)}"
    ngql = (
        f'FETCH PROP ON Person "{vid}" YIELD '
        "Person.firstName AS first_name, Person.lastName AS last_name, "
        "Person.birthday AS birthday, Person.creationDate AS creation_date"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"id": int(person_id), **r} for r in rows]


async def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:
    """Q-S2 -- non-indexed lookup by ``firstName`` (the deliberate scan probe).

    ``firstName`` carries no index by design -- Q-S2 is the full-scan counterpart
    to Q-S1's point lookup. The sentinel enumerates every Person through
    ``person_creationdate_idx`` and the trailing ``YIELD ... WHERE`` filters on
    ``firstName`` in graphd, which is exactly the scan-and-filter access path the
    probe means to measure.
    """
    name_lit = json.dumps(first_name)
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid, Person.firstName AS first_name, Person.lastName AS last_name "
        f"| YIELD $-.vid AS vid, $-.first_name AS first_name, $-.last_name AS last_name "
        f"WHERE $-.first_name == {name_lit}"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {"id": _vid_to_int(r["vid"]), "first_name": r["first_name"], "last_name": r["last_name"]} for r in rows
    ]


async def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed range scan over ``Post.creationDate``.

    ``post_creationdate_idx`` serves the half-open ``[start, end)`` window; the
    content column projects verbatim (image-only posts were stored as SQL NULL
    at load, so the client already hands back ``None``, matching the reference).
    """
    ngql = (
        f"LOOKUP ON Post WHERE Post.creationDate >= {_dt_literal(start_date)} "
        f"AND Post.creationDate < {_dt_literal(end_date)} "
        "YIELD id(vertex) AS vid, Post.creationDate AS creation_date, Post.content AS content"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {"id": _vid_to_int(r["vid"]), "creation_date": r["creation_date"], "content": r.get("content")}
        for r in rows
    ]


async def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:
    """Q-S4 -- non-indexed prefix scan over ``Person.locationIP``.

    Like Q-S2, this is a deliberate scan probe: ``locationIP`` carries no index,
    so the sentinel enumerates every Person through ``person_creationdate_idx``
    and the trailing ``YIELD ... WHERE ... STARTS WITH`` filters the prefix in
    graphd -- the scan-and-filter access path the probe means to measure. The
    sentinel enumeration is what supplies the "scan fallback" the distributed
    engine otherwise lacks for a bare tag scan.
    """
    prefix_lit = json.dumps(ip_prefix)
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid, Person.locationIP AS location_ip "
        f"| YIELD $-.vid AS vid, $-.location_ip AS location_ip WHERE $-.location_ip STARTS WITH {prefix_lit}"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"id": _vid_to_int(r["vid"]), "location_ip": r["location_ip"]} for r in rows]


async def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:
    """Q-S5 -- indexed sort plus pagination over ``Person.creationDate``.

    The sentinel enumerates through ``person_creationdate_idx``; the pipe sorts
    the projected stream descending and the two-argument ``LIMIT <offset>,
    <count>`` applies skip-then-take entirely server-side.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid, Person.creationDate AS creation_date "
        f"| ORDER BY $-.creation_date DESC | LIMIT {int(offset)}, {int(limit)}"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"id": _vid_to_int(r["vid"]), "creation_date": r["creation_date"]} for r in rows]


async def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed prefix scan over ``Person.email``.

    ``Person.email`` is stored as a single semicolon-joined string (NebulaGraph
    3.x has no tag-usable LIST type) with ``person_email_idx`` covering its
    leading bytes, so ``STARTS WITH`` is served by the index. LDBC emails are
    first-name-derived, so the joined string's first element is the one that
    matches the prefix and the matched address is recovered by splitting and
    picking the first element with the prefix -- the same value the reference's
    ``[e IN p.email WHERE e STARTS WITH prefix][0]`` yields.
    """
    prefix_literal = json.dumps(email_prefix)
    ngql = (
        f"LOOKUP ON Person WHERE Person.email STARTS WITH {prefix_literal} "
        "YIELD id(vertex) AS vid, Person.email AS email"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {
            "id": _vid_to_int(r["vid"]),
            "email": next((e for e in r["email"].split(";") if e.startswith(email_prefix)), ""),
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Category B: sorting & projection
# ---------------------------------------------------------------------------


async def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M1 -- indexed top-N over ``Person.creationDate`` (Q-S5 without the skip)."""
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid, Person.creationDate AS creation_date "
        f"| ORDER BY $-.creation_date DESC | LIMIT {int(limit)}"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"id": _vid_to_int(r["vid"]), "creation_date": r["creation_date"]} for r in rows]


async def _q_m2(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M2 -- non-indexed top-N over ``Person.firstName``.

    The sentinel enumerates every Person through ``person_creationdate_idx`` and
    the pipe heap-sorts the streamed ``firstName`` values. The sort key is
    unindexed, so ties at the LIMIT boundary resolve by each engine's scan order
    -- this query is an accepted cross-engine tie-break divergence, not an exact
    match.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid, Person.firstName AS first_name "
        f"| ORDER BY $-.first_name ASC | LIMIT {int(limit)}"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"id": _vid_to_int(r["vid"]), "first_name": r["first_name"]} for r in rows]


async def _q_m3(client: Any) -> list[dict[str, Any]]:
    """Q-M3 -- DISTINCT over ``Person.browserUsed``."""
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD Person.browserUsed AS browser_used "
        "| YIELD DISTINCT $-.browser_used AS browser_used"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"browser_used": r["browser_used"]} for r in rows]


# ---------------------------------------------------------------------------
# Category C: aggregation
# ---------------------------------------------------------------------------


async def _q_a1(client: Any) -> list[dict[str, Any]]:
    """Q-A1 -- COUNT of Person via index enumeration.

    The sentinel enumerates through ``person_creationdate_idx`` and the pipe
    aggregates to a single count. ``SHOW STATS`` would answer in O(1) but that
    is a different command class and result shape; the canonical query measures
    the scan-path count.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid | YIELD count(*) AS count"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"count": int(r["count"]) if r.get("count") is not None else 0} for r in rows]


async def _q_a2(client: Any) -> list[dict[str, Any]]:
    """Q-A2 -- MAX(creationDate).

    ``max`` runs over the native ``DATETIME`` stream and returns a native
    ``datetime``; it projects verbatim (no epoch coercion) for the comparison
    layer to fold. NebulaGraph streams every indexed value through graphd before
    aggregating rather than reading the index tail, so the cost scales with the
    Person cardinality even though the sort order is available.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD Person.creationDate AS cd "
        "| YIELD max($-.cd) AS max_creation_date"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [{"max_creation_date": r.get("max_creation_date")} for r in rows]


async def _q_a3(client: Any) -> list[dict[str, Any]]:
    """Q-A3 -- group persons by country via GO-pipe traversal.

    The pipeline enumerates persons, walks ``PERSON_IS_LOCATED_IN`` to the city,
    then ``PLACE_IS_PART_OF`` to the country, and groups the per-person stream
    into per-country counts. Each ``GO`` forwards only the column the next stage
    consumes, keeping the pipe buffer small.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS pid "
        "| GO FROM $-.pid OVER PERSON_IS_LOCATED_IN YIELD PERSON_IS_LOCATED_IN._dst AS cid "
        "| GO FROM $-.cid OVER PLACE_IS_PART_OF YIELD properties($$).name AS country_name "
        "| GROUP BY $-.country_name YIELD $-.country_name AS country_name, count(*) AS person_count"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {
            "country_name": r["country_name"],
            "person_count": int(r["person_count"]) if r.get("person_count") is not None else 0,
        }
        for r in rows
    ]


async def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in a date range.

    ``post_creationdate_idx`` serves the inclusive ``[start, end]`` window; the
    creator hop yields the Person VID (the id lives in the VID, not a property),
    which the GROUP BY counts and the pipe trims to top-N. The VID is stripped to
    the canonical integer id after the server-side aggregation.
    """
    ngql = (
        f"LOOKUP ON Post WHERE Post.creationDate >= {_dt_literal(start_date)} "
        f"AND Post.creationDate <= {_dt_literal(end_date)} "
        "YIELD id(vertex) AS post_vid "
        "| GO FROM $-.post_vid OVER POST_HAS_CREATOR YIELD id($$) AS person_vid "
        "| GROUP BY $-.person_vid YIELD $-.person_vid AS person_vid, count(*) AS post_count "
        f"| ORDER BY $-.post_count DESC | LIMIT {int(limit)}"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {
            "person_id": _vid_to_int(r["person_vid"]),
            "post_count": int(r["post_count"]) if r.get("post_count") is not None else 0,
        }
        for r in rows
    ]


async def _q_a5(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A5 -- top-N forums by member count.

    Every membership edge is enumerated by walking ``HAS_MEMBER REVERSELY`` from
    every Person (the sentinel enumeration), grouped server-side per forum. The
    final ``(member_count DESC, forum_id ASC)`` ordering is applied client-side
    so the id tie-break compares integers rather than the string VID.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} YIELD id(vertex) AS pid "
        "| GO FROM $-.pid OVER HAS_MEMBER REVERSELY YIELD id($$) AS forum_vid, properties($$).title AS title "
        "| GROUP BY $-.forum_vid, $-.title "
        "YIELD $-.forum_vid AS forum_vid, $-.title AS title, count(*) AS member_count"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    forums = [
        {
            "id": _vid_to_int(r["forum_vid"]),
            "title": r.get("title", ""),
            "member_count": int(r["member_count"]) if r.get("member_count") is not None else 0,
        }
        for r in rows
    ]
    forums.sort(key=lambda f: (-f["member_count"], f["id"]))
    return forums[: int(limit)]


async def _q_a6(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A6 -- most-used tags across Posts and Comments.

    Post and Comment usage are counted in two independent server-side
    aggregations (each riding its own ``*_creationdate_idx`` sentinel and
    ``GROUP BY`` over the message->tag hop), then merged client-side. Splitting
    by message type keeps each pipe's fan-out to a single label and the group
    cardinality bounded by the tag count. The final ``(usage_count DESC, id
    ASC)`` ordering is client-side for an integer id tie-break.
    """
    post_ngql = (
        f"LOOKUP ON Post WHERE Post.creationDate >= {_DT_MIN} YIELD id(vertex) AS mv "
        "| GO FROM $-.mv OVER POST_HAS_TAG YIELD id($$) AS tag_vid, properties($$).name AS name "
        "| GROUP BY $-.tag_vid, $-.name YIELD $-.tag_vid AS tag_vid, $-.name AS name, count(*) AS c"
    )
    comment_ngql = (
        f"LOOKUP ON `Comment` WHERE `Comment`.creationDate >= {_DT_MIN} YIELD id(vertex) AS mv "
        "| GO FROM $-.mv OVER COMMENT_HAS_TAG YIELD id($$) AS tag_vid, properties($$).name AS name "
        "| GROUP BY $-.tag_vid, $-.name YIELD $-.tag_vid AS tag_vid, $-.name AS name, count(*) AS c"
    )
    usage: dict[str, dict[str, Any]] = {}
    for ngql in (post_ngql, comment_ngql):
        for r in cast(list[dict[str, Any]], await client.afetch(ngql)):
            tag_vid = r.get("tag_vid")
            if tag_vid is None:
                continue
            entry = usage.setdefault(tag_vid, {"name": r.get("name", ""), "count": 0})
            entry["count"] += int(r["c"]) if r.get("c") is not None else 0
    tags = [
        {"id": _vid_to_int(tag_vid), "name": entry["name"], "usage_count": entry["count"]}
        for tag_vid, entry in usage.items()
    ]
    tags.sort(key=lambda t: (-t["usage_count"], t["id"]))
    return tags[: int(limit)]


async def _q_a7(client: Any, *, threshold: int) -> list[dict[str, Any]]:
    """Q-A7 -- persons whose out-degree over KNOWS exceeds a threshold.

    KNOWS is stored one-directionally, so a person's friend count is the
    outbound ``GO ... OVER KNOWS`` fan-out. Enumerate every Person, count its
    outbound edges with a server-side GROUP BY carrying the name columns as group
    keys, and keep the groups above the threshold. Ordered by ``friend_count``
    descending client-side.
    """
    ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS pid, Person.firstName AS first_name, Person.lastName AS last_name "
        "| GO FROM $-.pid OVER KNOWS "
        "YIELD $-.pid AS pid, $-.first_name AS first_name, $-.last_name AS last_name "
        "| GROUP BY $-.pid, $-.first_name, $-.last_name "
        "YIELD $-.pid AS pid, $-.first_name AS first_name, $-.last_name AS last_name, count(*) AS friend_count"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    result = [
        {
            "id": _vid_to_int(r["pid"]),
            "first_name": r.get("first_name", ""),
            "last_name": r.get("last_name", ""),
            "friend_count": int(r["friend_count"]) if r.get("friend_count") is not None else 0,
        }
        for r in rows
        if r.get("friend_count") is not None and int(r["friend_count"]) > int(threshold)
    ]
    result.sort(key=lambda p: -p["friend_count"])
    return result


# ---------------------------------------------------------------------------
# Category D: set operations
# ---------------------------------------------------------------------------


async def _q_t1(client: Any, *, person_a_id: int, person_b_id: int) -> list[dict[str, Any]]:
    """Q-T1 -- common outbound neighbours of two persons via nGQL INTERSECT.

    Each side walks outbound KNOWS from a seed VID and projects the neighbour's
    VID plus name; ``INTERSECT`` keeps rows present on both sides. The VID is the
    identity carried through the set operation and stripped to the integer id
    afterwards.
    """
    vid_a = f"person_{int(person_a_id)}"
    vid_b = f"person_{int(person_b_id)}"
    side = (
        'GO FROM "{vid}" OVER KNOWS YIELD id($$) AS vid, '
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name"
    )
    ngql = f"({side.format(vid=vid_a)}) INTERSECT ({side.format(vid=vid_b)})"
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {"id": _vid_to_int(r["vid"]), "first_name": r.get("first_name", ""), "last_name": r.get("last_name", "")}
        for r in rows
    ]


async def _q_t2(client: Any, *, forum_id: int) -> list[dict[str, Any]]:
    """Q-T2 -- persons who created OR liked a post in a forum, via nGQL UNION.

    Both sides start from the forum's posts (``CONTAINER_OF``); the first walks
    to post creators (``POST_HAS_CREATOR``), the second to post likers
    (``LIKES_POST REVERSELY``). ``UNION`` deduplicates the combined person set.
    """
    forum_vid = f"forum_{int(forum_id)}"
    creators = (
        f'GO FROM "{forum_vid}" OVER CONTAINER_OF YIELD id($$) AS post_vid '
        "| GO FROM $-.post_vid OVER POST_HAS_CREATOR YIELD id($$) AS vid, "
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name"
    )
    likers = (
        f'GO FROM "{forum_vid}" OVER CONTAINER_OF YIELD id($$) AS post_vid '
        "| GO FROM $-.post_vid OVER LIKES_POST REVERSELY YIELD id($$) AS vid, "
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name"
    )
    ngql = f"({creators}) UNION ({likers})"
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {"id": _vid_to_int(r["vid"]), "first_name": r.get("first_name", ""), "last_name": r.get("last_name", "")}
        for r in rows
    ]


async def _q_t3(client: Any) -> list[dict[str, Any]]:
    """Q-T3 -- persons with no outbound KNOWS edge (anti-join).

    Computed as a client-side set difference: enumerate every Person with its
    name, separately enumerate the distinct persons that have at least one
    outbound KNOWS edge, and keep the persons absent from the second set.
    Expressing the anti-join server-side would need a full-graph MINUS whose
    right side streams every KNOWS edge; the two-fetch form keeps each nGQL
    statement a single simple stage.
    """
    all_ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} "
        "YIELD id(vertex) AS vid, Person.firstName AS first_name, Person.lastName AS last_name"
    )
    with_friends_ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} YIELD id(vertex) AS pid "
        "| GO FROM $-.pid OVER KNOWS YIELD DISTINCT $-.pid AS pid"
    )
    with_friends: set[str] = {
        r["pid"] for r in cast(list[dict[str, Any]], await client.afetch(with_friends_ngql)) if r.get("pid") is not None
    }
    result: list[dict[str, Any]] = []
    for r in cast(list[dict[str, Any]], await client.afetch(all_ngql)):
        vid = r.get("vid")
        if vid is None or vid in with_friends:
            continue
        result.append(
            {"id": _vid_to_int(vid), "first_name": r.get("first_name", ""), "last_name": r.get("last_name", "")}
        )
    return result


# ---------------------------------------------------------------------------
# Category E: multi-hop traversal
# ---------------------------------------------------------------------------


async def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:
    """Q-G1 -- friends' most recent messages (LDBC IS-2 shape).

    Walk outbound KNOWS to each friend, then ``POST_HAS_CREATOR`` /
    ``COMMENT_HAS_CREATOR`` reversely to the messages they authored (Post and
    Comment are separate tags, hence two hops unioned client-side). The reference
    orders by ``(creationDate DESC, message-id DESC)`` and the message-id
    tie-break is an integer, so the ordering runs client-side over the stripped
    integer ids; ``creationDate`` sorts as a native ``datetime``.
    """
    vid = f"person_{int(person_id)}"
    collected: list[dict[str, Any]] = []
    for edge in ("POST_HAS_CREATOR", "COMMENT_HAS_CREATOR"):
        ngql = (
            f'GO FROM "{vid}" OVER KNOWS YIELD id($$) AS friend_vid '
            f"| GO FROM $-.friend_vid OVER {edge} REVERSELY "
            "YIELD $-.friend_vid AS friend_vid, id($$) AS msg_vid, "
            "properties($$).content AS content, properties($$).creationDate AS creation_date"
        )
        collected.extend(
            {
                "friend_id": _vid_to_int(r["friend_vid"]),
                "content_id": _vid_to_int(r["msg_vid"]),
                "content": r.get("content"),
                "creation_date": r.get("creation_date"),
            }
            for r in cast(list[dict[str, Any]], await client.afetch(ngql))
        )
    collected.sort(key=lambda m: (m["creation_date"], m["content_id"]), reverse=True)
    return [
        {"friend_id": m["friend_id"], "content_id": m["content_id"], "content": m["content"]}
        for m in collected[: int(limit)]
    ]


async def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:
    """Q-G2 -- forums a person's 1-2 hop friends joined after a date, with post counts.

    A single mega-pipeline (friend fan-out -> memberships -> posts -> creator
    filter) overflows graphd's pipe buffer at SF1, so the work splits into two
    small stages joined client-side, keyed on VIDs:

    * Stage A -- friends-of-friends (``GO 1 TO 2 STEPS``, seed excluded) whose
      ``HAS_MEMBER.joinDate`` is after the bound, yielding the qualifying
      ``(friend, forum)`` pairs and each forum's title.
    * Stage B -- the same friends' authored posts and each post's containing
      forum, yielding ``(friend, forum)`` pairs.

    Client-side, every stage-B pair that also qualifies in stage A increments its
    forum's post count; each qualifying forum is emitted with that count (zero
    when the friend authored no post there, matching the reference's OPTIONAL
    MATCH). Ordered ``(post_count DESC, forum_id ASC)``.
    """
    seed_vid = f"person_{int(person_id)}"
    join_lit = _dt_literal(join_date)

    memberships_ngql = (
        f'GO 1 TO 2 STEPS FROM "{seed_vid}" OVER KNOWS WHERE id($$) != "{seed_vid}" '
        "YIELD DISTINCT id($$) AS friend_vid "
        "| GO FROM $-.friend_vid OVER HAS_MEMBER REVERSELY "
        f"WHERE HAS_MEMBER.joinDate > {join_lit} "
        "YIELD $-.friend_vid AS friend_vid, id($$) AS forum_vid, properties($$).title AS forum_title"
    )
    qualifying_pairs: set[tuple[str, str]] = set()
    forum_titles: dict[str, str] = {}
    for r in cast(list[dict[str, Any]], await client.afetch(memberships_ngql)):
        friend_vid = r.get("friend_vid")
        forum_vid = r.get("forum_vid")
        if friend_vid is None or forum_vid is None:
            continue
        qualifying_pairs.add((friend_vid, forum_vid))
        forum_titles[forum_vid] = r.get("forum_title", "")

    friend_posts_ngql = (
        f'GO 1 TO 2 STEPS FROM "{seed_vid}" OVER KNOWS WHERE id($$) != "{seed_vid}" '
        "YIELD DISTINCT id($$) AS friend_vid "
        "| GO FROM $-.friend_vid OVER POST_HAS_CREATOR REVERSELY "
        "YIELD $-.friend_vid AS friend_vid, id($$) AS post_vid "
        "| GO FROM $-.post_vid OVER CONTAINER_OF REVERSELY "
        "YIELD $-.friend_vid AS friend_vid, id($$) AS forum_vid"
    )
    counts: dict[str, int] = {}
    for r in cast(list[dict[str, Any]], await client.afetch(friend_posts_ngql)):
        friend_vid = r.get("friend_vid")
        forum_vid = r.get("forum_vid")
        if friend_vid is None or forum_vid is None:
            continue
        if (friend_vid, forum_vid) in qualifying_pairs:
            counts[forum_vid] = counts.get(forum_vid, 0) + 1

    results: list[dict[str, Any]] = [
        {"forum_id": _vid_to_int(fv), "forum_title": title, "post_count": counts.get(fv, 0)}
        for fv, title in forum_titles.items()
    ]
    results.sort(key=lambda r: (-int(r["post_count"]), int(r["forum_id"])))
    return results


async def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:
    """Q-G3 -- directed shortest path between two persons over KNOWS.

    KNOWS is stored one-directionally, matching the reference's directed
    ``shortestPath((a)-[:KNOWS*..10]->(b))``; the traversal is therefore directed
    (no ``BIDIRECT``) and capped at ten steps. The client renders a path value
    through its ``str`` fallback -- ``("person_933" )-[:KNOWS@0{}]->("person_4139"
    )-...`` -- so the VID sequence is recovered by matching the quoted VIDs in
    order. The endpoints are dropped and the interior VIDs strip to the canonical
    integer ids. An unreachable pair yields no row; a coincident source/target
    yields ``path_length=0`` with no intermediates.
    """
    src_vid = f"person_{int(source_id)}"
    dst_vid = f"person_{int(target_id)}"
    ngql = f'FIND SHORTEST PATH FROM "{src_vid}" TO "{dst_vid}" OVER KNOWS UPTO 10 STEPS YIELD path AS p'
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    if not rows:
        return []
    path_obj = rows[0].get("p")
    if path_obj is None:
        return []
    vids = re.findall(r'"([A-Za-z]+_\d+)"', str(path_obj))
    if not vids:
        return []
    id_list = [_vid_to_int(vid) for vid in vids]
    path_length = len(id_list) - 1
    if path_length <= 0:
        return [{"path_length": 0, "intermediate_ids": []}]
    return [{"path_length": path_length, "intermediate_ids": id_list[1:-1]}]


async def _q_g4(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G4 -- friends-of-friends (exactly two directed KNOWS hops) sharing an interest Tag.

    Stage 1 collects the seed's interest-Tag VIDs. Stage 2 enumerates every
    person exactly two directed KNOWS hops out (seed excluded) and fans each over
    ``HAS_INTEREST`` to pair it with its Tags. Client-side, pairs whose Tag VID is
    in the seed's interest set are kept and deduplicated. The friend-of-friend's
    integer id is the VID-prefix strip.
    """
    seed_vid = f"person_{int(person_id)}"
    interests_ngql = f'GO FROM "{seed_vid}" OVER HAS_INTEREST YIELD id($$) AS tag_vid'
    source_tag_vids: set[str] = {
        r["tag_vid"] for r in cast(list[dict[str, Any]], await client.afetch(interests_ngql)) if r.get("tag_vid") is not None
    }

    fof_ngql = (
        f'GO 2 STEPS FROM "{seed_vid}" OVER KNOWS WHERE id($$) != "{seed_vid}" '
        "YIELD DISTINCT id($$) AS fof_vid, "
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name "
        "| GO FROM $-.fof_vid OVER HAS_INTEREST "
        "YIELD $-.fof_vid AS fof_vid, $-.first_name AS first_name, $-.last_name AS last_name, "
        "id($$) AS tag_vid, properties($$).name AS shared_tag"
    )
    seen: set[tuple[int, str]] = set()
    results: list[dict[str, Any]] = []
    for r in cast(list[dict[str, Any]], await client.afetch(fof_ngql)):
        tag_vid = r.get("tag_vid")
        fof_vid = r.get("fof_vid")
        if tag_vid is None or fof_vid is None or tag_vid not in source_tag_vids:
            continue
        fof_id = _vid_to_int(fof_vid)
        shared_tag = r.get("shared_tag", "")
        key = (fof_id, shared_tag)
        if key in seen:
            continue
        seen.add(key)
        results.append(
            {
                "id": fof_id,
                "first_name": r.get("first_name", ""),
                "last_name": r.get("last_name", ""),
                "shared_tag": shared_tag,
            }
        )
    return results


async def _q_g5(client: Any, *, place_id: int, max_depth: int) -> list[dict[str, Any]]:
    """Q-G5 -- transitive walk UP the Place ``PLACE_IS_PART_OF`` hierarchy.

    ``GO`` does not tag reached vertices with their hop distance, so depth is
    recovered by issuing one ``GO <d> STEPS`` per level and labelling the result
    with the loop index; depth 0 is a direct ``FETCH PROP`` on the start place.
    The hierarchy is a strict child->parent tree, so each level yields at most one
    ancestor and the loop stops at the first empty level. ``placeType`` maps to
    the canonical ``type`` column (``type`` is a reserved word renamed at load).
    """
    start_vid = f"place_{int(place_id)}"
    results: list[dict[str, Any]] = []

    fetch_ngql = f'FETCH PROP ON Place "{start_vid}" YIELD Place.name AS place_name, Place.placeType AS place_type'
    results.extend(
        {"id": int(place_id), "name": r.get("place_name", ""), "type": r.get("place_type", ""), "depth": 0}
        for r in cast(list[dict[str, Any]], await client.afetch(fetch_ngql))
    )

    for depth in range(1, int(max_depth) + 1):
        step_ngql = (
            f'GO {depth} STEPS FROM "{start_vid}" OVER PLACE_IS_PART_OF '
            "YIELD id($$) AS place_vid, properties($$).name AS place_name, properties($$).placeType AS place_type"
        )
        step_rows = cast(list[dict[str, Any]], await client.afetch(step_ngql))
        if not step_rows:
            break
        for r in step_rows:
            vid = r.get("place_vid")
            if vid is None:
                continue
            results.append(
                {
                    "id": _vid_to_int(str(vid)),
                    "name": r.get("place_name", ""),
                    "type": r.get("place_type", ""),
                    "depth": depth,
                }
            )
    return results


async def _q_g6(client: Any) -> list[dict[str, Any]]:
    """Q-G6 -- every Forum with its member count, keeping zero-member forums.

    A bare ``Forum`` scan is illegal (no index), so every Forum is reached
    through its mandatory moderator: enumerate every Person and walk
    ``HAS_MODERATOR REVERSELY`` to yield each Forum exactly once. Member counts
    come from a separate enumeration walking ``HAS_MEMBER REVERSELY`` grouped per
    forum. Client-side, every enumerated forum is emitted with ``counts.get(fv,
    0)`` so zero-member forums survive (the reference's OPTIONAL MATCH). Ordered
    by member count descending.
    """
    forums_ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} YIELD id(vertex) AS pid "
        "| GO FROM $-.pid OVER HAS_MODERATOR REVERSELY "
        "YIELD DISTINCT id($$) AS forum_vid, properties($$).title AS title"
    )
    forum_rows = cast(list[dict[str, Any]], await client.afetch(forums_ngql))

    counts_ngql = (
        f"LOOKUP ON Person WHERE Person.creationDate >= {_DT_MIN} YIELD id(vertex) AS pid "
        "| GO FROM $-.pid OVER HAS_MEMBER REVERSELY YIELD id($$) AS forum_vid "
        "| GROUP BY $-.forum_vid YIELD $-.forum_vid AS forum_vid, count(*) AS member_count"
    )
    counts: dict[str, int] = {}
    for r in cast(list[dict[str, Any]], await client.afetch(counts_ngql)):
        fv = r.get("forum_vid")
        if fv is not None:
            counts[fv] = int(r["member_count"]) if r.get("member_count") is not None else 0

    results: list[dict[str, Any]] = []
    seen: set[str] = set()
    for r in forum_rows:
        fv = r.get("forum_vid")
        if fv is None or fv in seen:
            continue
        seen.add(fv)
        results.append({"id": _vid_to_int(fv), "title": r.get("title", ""), "member_count": counts.get(fv, 0)})
    results.sort(key=lambda x: -int(x["member_count"]))
    return results


async def _q_g7(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G7 -- a person's direct friends with the friendship date.

    One outbound KNOWS hop; ``KNOWS.creationDate`` is the edge property carrying
    the friendship timestamp, projected as a native ``datetime`` for the
    comparison layer to fold. The friend's integer id is the VID-prefix strip.
    """
    vid = f"person_{int(person_id)}"
    ngql = (
        f'GO FROM "{vid}" OVER KNOWS YIELD id($$) AS vid, '
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name, "
        "KNOWS.creationDate AS friendship_date"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {
            "id": _vid_to_int(r["vid"]),
            "first_name": r.get("first_name", ""),
            "last_name": r.get("last_name", ""),
            "friendship_date": r.get("friendship_date"),
        }
        for r in rows
    ]


async def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-G8 -- posts in a date range with their creator and each tag.

    ``post_creationdate_idx`` serves the ``[start, end)`` window; the creator hop
    and the tag hop fan the post out to one row per (post, tag), forwarding the
    post's content and the creator's name through each stage. Content projects
    verbatim (``None`` for image-only posts).
    """
    ngql = (
        f"LOOKUP ON Post WHERE Post.creationDate >= {_dt_literal(start_date)} "
        f"AND Post.creationDate < {_dt_literal(end_date)} "
        "YIELD id(vertex) AS post_vid, Post.content AS content "
        "| GO FROM $-.post_vid OVER POST_HAS_CREATOR "
        "YIELD $-.post_vid AS post_vid, $-.content AS content, "
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name "
        "| GO FROM $-.post_vid OVER POST_HAS_TAG "
        "YIELD $-.post_vid AS post_vid, $-.content AS content, "
        "$-.first_name AS first_name, $-.last_name AS last_name, properties($$).name AS name"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    return [
        {
            "id": _vid_to_int(r["post_vid"]),
            "content": r.get("content"),
            "first_name": r.get("first_name", ""),
            "last_name": r.get("last_name", ""),
            "name": r.get("name", ""),
        }
        for r in rows
    ]


async def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:
    """Q-G9 -- comments replying to a post, with each comment's creator.

    Comments that reply to a Post use ``REPLY_OF_POST`` (Comment -> Post), so the
    post reaches its replies by walking that edge reversely; a second hop over
    ``COMMENT_HAS_CREATOR`` attaches the author. ``creationDate`` projects as a
    native ``datetime`` and the rows are ordered by it descending client-side.
    """
    post_vid = f"post_{int(post_id)}"
    ngql = (
        f'GO FROM "{post_vid}" OVER REPLY_OF_POST REVERSELY '
        "YIELD id($$) AS comment_vid, properties($$).content AS content, "
        "properties($$).creationDate AS creation_date "
        "| GO FROM $-.comment_vid OVER COMMENT_HAS_CREATOR "
        "YIELD $-.comment_vid AS comment_vid, $-.content AS content, $-.creation_date AS creation_date, "
        "properties($$).firstName AS first_name, properties($$).lastName AS last_name"
    )
    rows = cast(list[dict[str, Any]], await client.afetch(ngql))
    result = [
        {
            "comment_id": _vid_to_int(r["comment_vid"]),
            "content": r.get("content"),
            "creation_date": r.get("creation_date"),
            "first_name": r.get("first_name", ""),
            "last_name": r.get("last_name", ""),
        }
        for r in rows
    ]
    result.sort(key=lambda c: c["creation_date"], reverse=True)
    return result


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
