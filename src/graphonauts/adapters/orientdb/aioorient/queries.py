"""OrientDB native-syntax bindings (extended SQL via the aioorient binary protocol).

Each entry in ``QUERIES`` is keyed by the canonical id from
``base.queries.QUERY_CATALOG`` and carries the OrientDB extended SQL the aioorient
client should execute. OrientDB accepts ``:name`` named parameters anywhere a
literal would go; the binary codec carries the canonical params dict as a typed
map straight through, so ``:person_id`` binds to the catalog's ``person_id``
integer without per-adapter coercion. Queries whose text depends on the parameter
values (date-range bounds spliced into a ``date(...)`` literal, ``LIKE`` patterns,
multi-statement traversals) are expressed as callables instead of plain strings.

Temporal handling follows the cross-engine storage unification: OrientDB stores
``creationDate`` / ``joinDate`` as native ``DATETIME`` and ``birthday`` as native
``DATE`` (the loader parses the ISO archive into Python ``datetime`` / ``date`` and
the aioorient encoder maps those to the native wire types). Queries therefore
compare against native datetime literals -- ``date('2010-06-01 00:00:00.000',
'yyyy-MM-dd HH:mm:ss.SSS')`` -- rather than epoch-millisecond integers, and they
project the raw native column. The comparison layer (``base/compare.py``) folds
whatever the driver returns (a Python ``datetime`` / ``date``) onto canonical
epoch-milliseconds, so no explicit epoch projection is needed on the query side.

Two representation gaps are reconciled here so OrientDB rows match the Neo4j gold:

* Empty ``content`` -- image-only Posts and body-less Comments carry an empty
  string in the archive, which the loader stores verbatim, whereas the reference
  returns ``null``. Queries projecting ``content`` are callables that coalesce a
  falsy value to ``None`` after fetch.
* ``birthday`` is a calendar date at UTC midnight, so its native ``DATE`` folds to
  the same instant the reference's date-string does.

``Q-M2`` (``ORDER BY firstName`` with no supporting index) is retained but is the
one query OrientDB is not expected to match: the engine does not order a large
unindexed projection deterministically, so it is the documented exception in the
unification matrix, mirroring the other property-graph engines.
"""

from datetime import datetime
from typing import Any, cast

from graphonauts.base.queries import NativeQuery


def _iso_to_orient_dt(iso: str) -> str:
    """Render an ISO-8601 timestamp as an OrientDB ``date(...)`` literal in UTC.

    The catalog ships temporal bounds as RFC 3339 strings with an explicit
    ``+00:00`` offset. OrientDB stores the temporal columns as native
    millisecond-precision ``DATETIME``, so a range predicate has to compare
    against a native datetime rather than an epoch integer. This helper parses
    the offset-aware string, renders its UTC wall-clock components to OrientDB's
    default ``yyyy-MM-dd HH:mm:ss.SSS`` shape, and wraps them in the ``date()``
    function so the parser materialises a native datetime. The container runs
    with ``TZ=UTC`` so the format-string parse and the stored values share one
    timezone, keeping the millisecond-precision comparison exact.
    """
    dt = datetime.fromisoformat(iso)
    stamp = dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return f"date('{stamp}', 'yyyy-MM-dd HH:mm:ss.SSS')"


def _coalesce_content(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Map an empty ``content`` string to ``None`` to match the reference.

    LDBC image-only Posts and body-less Comments carry an empty string in the
    archive; the loader stores it verbatim while the Neo4j reference returns
    ``null``. Folding the falsy value to ``None`` here keeps the multiset of
    rows identical across engines without touching the loader.
    """
    return [{**r, "content": (r.get("content") or None)} for r in rows]


_Q_S4_SQL = "SELECT id, locationIP AS location_ip FROM Person WHERE locationIP LIKE :pattern"

_Q_S6_SQL = "SELECT id, email[0] AS email FROM Person WHERE email[0] LIKE :pattern"


async def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed range scan over ``Post.creationDate``.

    Ranges over the Post class (the catalogue's Q-S3 windows over Post, not the
    earlier Person variant) with the half-open ``[start, end)`` bounds. The
    bounds are spliced in as native ``date(...)``
    literals so the ``NOTUNIQUE`` index on ``Post.creationDate`` serves the
    predicate as a range probe against the native ``DATETIME`` column. Empty
    ``content`` is coalesced to ``None``.
    """
    sql = (
        "SELECT id, creationDate AS creation_date, content FROM Post "
        f"WHERE creationDate >= {_iso_to_orient_dt(start_date)} "
        f"AND creationDate < {_iso_to_orient_dt(end_date)}"
    )
    return _coalesce_content(await client.afetch(sql, {}))


async def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:
    """Q-S4 -- non-indexed prefix scan over ``Person.locationIP``.

    Builds the SQL ``LIKE`` pattern client-side by appending ``%`` to the
    catalog prefix, then binds it as a single parameter. ``locationIP`` carries
    no index, so the planner walks the full Person class and pattern-matches
    each row -- the scan half of the index-vs-scan pairing with Q-S6.
    """
    return cast(list[dict[str, Any]], await client.afetch(_Q_S4_SQL, {"pattern": f"{ip_prefix}%"}))


async def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed prefix scan over ``Person.email``.

    ``Person.email`` is an ``EMBEDDEDLIST STRING``. A bare ``email LIKE`` matches
    against the list's string form rather than its elements, so the predicate is
    anchored on the first element instead: every LDBC address for a person shares
    the same ``firstName+id`` local part, so ``email[0] LIKE 'prefix%'`` selects
    exactly the persons whose addresses start with the prefix, and ``email[0]`` is
    itself a valid matching address -- the same value the reference projects as
    the first matching element. The pattern is built client-side.
    """
    return cast(list[dict[str, Any]], await client.afetch(_Q_S6_SQL, {"pattern": f"{email_prefix}%"}))


async def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in a date range.

    Filters Posts by an inclusive ``[start, end]`` window against the native
    ``DATETIME`` column (spliced ``date(...)`` literals), traverses
    ``out('POST_HAS_CREATOR')`` to land on the creator Person, groups by the
    LDBC id, counts Posts per creator, and returns the top-N by count.
    """
    sql = (
        "SELECT out('POST_HAS_CREATOR')[0].id AS person_id, COUNT(*) AS post_count "
        "FROM Post "
        f"WHERE creationDate >= {_iso_to_orient_dt(start_date)} "
        f"AND creationDate <= {_iso_to_orient_dt(end_date)} "
        "GROUP BY person_id ORDER BY post_count DESC LIMIT :limit"
    )
    return cast(list[dict[str, Any]], await client.afetch(sql, {"limit": int(limit)}))


async def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:
    """Q-G1 -- friend-of-friend recent messages (LDBC IS-2).

    Two LET subqueries enter at the seed Person and chain-traverse
    ``out('KNOWS').in('POST_HAS_CREATOR')`` (and the COMMENT variant) to land
    directly on the messages each direct friend authored; ``UNIONALL`` merges
    them and the outer SELECT sorts by ``(creation_date DESC, content_id DESC)``
    for the deterministic top-N. Empty ``content`` is coalesced to ``None``.
    """
    sql = (
        "SELECT friend_id, content_id, content FROM ("
        "SELECT EXPAND($all) "
        "LET $posts = ("
        "SELECT out('POST_HAS_CREATOR')[0].id AS friend_id, "
        "id AS content_id, content AS content, creationDate AS creation_date "
        "FROM (SELECT EXPAND(out('KNOWS').in('POST_HAS_CREATOR')) "
        "FROM Person WHERE id = :person_id)"
        "), "
        "    $comments = ("
        "SELECT out('COMMENT_HAS_CREATOR')[0].id AS friend_id, "
        "id AS content_id, content AS content, creationDate AS creation_date "
        "FROM (SELECT EXPAND(out('KNOWS').in('COMMENT_HAS_CREATOR')) "
        "FROM Person WHERE id = :person_id)"
        "), "
        "    $all = UNIONALL($posts, $comments)"
        ") ORDER BY creation_date DESC, content_id DESC LIMIT :limit"
    )
    rows = await client.afetch(sql, {"person_id": int(person_id), "limit": int(limit)})
    return _coalesce_content(rows)


async def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:
    """Q-G2 -- friends-of-friends forums joined after a date, with post counts (LDBC IC-5).

    Expressed as a multi-step traversal because the reference couples three
    facts per forum -- membership by a friend-of-friend, a join-date filter on
    that membership edge, and a per-friend post count within the same forum --
    and OrientDB has no single-statement idiom that groups an optional count at
    this scale cleanly.

    The first step resolves the friend-of-friend set: a ``KNOWS`` traversal to
    depth two from the seed, deduplicated and with the seed itself removed. The
    second step walks each friend's incoming ``HAS_MEMBER`` edges and keeps those
    whose native ``joinDate`` is strictly after the bound, yielding the qualifying
    ``(forum, friend)`` pairs and the forum titles. The third step collects the
    friends' authored Posts and the forum each Post sits in. The counts are then folded
    in Python: a forum appears once it has any qualifying member (post count zero
    if those friends authored nothing there), and each Post increments its
    forum only when its ``(forum, creator)`` pair is a qualifying membership.
    Rows sort by post count descending, then forum id ascending.
    """
    pid = int(person_id)
    dt = _iso_to_orient_dt(join_date)
    fof = await client.afetch(
        "SELECT @rid AS rid FROM ("
        "TRAVERSE out('KNOWS') FROM (SELECT FROM Person WHERE id = :pid) MAXDEPTH 2"
        ") WHERE id <> :pid",
        {"pid": pid},
    )
    rids = sorted({str(r["rid"]) for r in fof if r.get("rid") is not None})
    if not rids:
        return []
    rid_list = ", ".join(rids)
    memberships = await client.afetch(
        "SELECT outV().id AS forum_id, outV().title AS forum_title, inV().id AS friend_id "
        f"FROM (SELECT EXPAND(inE('HAS_MEMBER')) FROM Person WHERE @rid IN [{rid_list}]) "
        f"WHERE joinDate > {dt}",
        {},
    )
    forum_title: dict[int, Any] = {}
    qualifying: set[tuple[int, int]] = set()
    for m in memberships:
        if m.get("forum_id") is None or m.get("friend_id") is None:
            continue
        fid = int(m["forum_id"])
        forum_title[fid] = m["forum_title"]
        qualifying.add((fid, int(m["friend_id"])))
    if not qualifying:
        return []
    posts = await client.afetch(
        "SELECT out('POST_HAS_CREATOR')[0].id AS creator_id, in('CONTAINER_OF')[0].id AS forum_id "
        f"FROM (SELECT EXPAND(in('POST_HAS_CREATOR')) FROM Person WHERE @rid IN [{rid_list}])",
        {},
    )
    counts: dict[int, int] = {fid: 0 for fid in forum_title}
    for p in posts:
        if p.get("creator_id") is None or p.get("forum_id") is None:
            continue
        key = (int(p["forum_id"]), int(p["creator_id"]))
        if key in qualifying:
            counts[int(p["forum_id"])] += 1
    rows = [
        {"forum_id": fid, "forum_title": forum_title[fid], "post_count": count}
        for fid, count in counts.items()
    ]
    rows.sort(key=lambda r: (-r["post_count"], r["forum_id"]))
    return rows


async def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:
    """Q-G3 -- shortest path between two persons via ``shortestPath()``.

    OrientDB's ``shortestPath()`` takes source and target vertex RIDs and returns
    the RID list along the discovered path. The catalog ships integer LDBC ids,
    so the callable resolves the endpoints' RIDs through a pair of id-keyed
    lookups first. ``'OUT'`` follows KNOWS in its stored direction to match the
    reference's directed ``(a)-[:KNOWS*]->(b)`` semantics (an undirected ``BOTH``
    walk would find a shorter, wrong path), and ``'KNOWS'`` constrains the walk to
    that edge class. The path length is the edge count; the endpoints are dropped
    from ``intermediate_ids`` per the canonical convention, and a final lookup
    maps the surviving RIDs back to their integer ids in path order. Unreachable
    or unknown endpoints yield zero rows; ``source == target`` collapses to length
    zero with no intermediates.
    """
    src_rows = await client.afetch("SELECT @rid AS rid FROM Person WHERE id = :id", {"id": int(source_id)})
    dst_rows = await client.afetch("SELECT @rid AS rid FROM Person WHERE id = :id", {"id": int(target_id)})
    if not src_rows or not dst_rows:
        return []
    src_rid = str(src_rows[0]["rid"])
    dst_rid = str(dst_rows[0]["rid"])
    path_rows = await client.afetch(
        f"SELECT shortestPath({src_rid}, {dst_rid}, 'OUT', 'KNOWS') AS path",
        {},
    )
    if not path_rows:
        return []
    rid_list = list(path_rows[0].get("path") or [])
    if not rid_list:
        return []
    path_length = len(rid_list) - 1
    if path_length <= 0:
        return [{"path_length": 0, "intermediate_ids": []}]
    intermediate_rids = [str(rid) for rid in rid_list[1:-1]]
    if not intermediate_rids:
        return [{"path_length": path_length, "intermediate_ids": []}]
    rid_str = ", ".join(intermediate_rids)
    id_rows = await client.afetch(
        f"SELECT @rid AS rid, id FROM Person WHERE @rid IN [{rid_str}]",
        {},
    )
    rid_to_id = {str(row["rid"]): int(row["id"]) for row in id_rows}
    intermediate_ids = [rid_to_id[rid] for rid in intermediate_rids if rid in rid_to_id]
    return [{"path_length": path_length, "intermediate_ids": intermediate_ids}]


async def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-G8 -- posts with creator and tags in a one-day window (3-way join).

    A ``MATCH`` pattern anchors on Posts whose native ``creationDate`` falls in
    the half-open ``[start, end)`` window (spliced ``date(...)`` literals), then
    joins each Post to its tags and its creator. A Post carrying several tags
    yields one row per tag, matching the reference's row-per-(post, tag)
    cardinality. Empty ``content`` is coalesced to ``None``.
    """
    sql = (
        "MATCH {class: Post, as: po, where: (creationDate >= "
        f"{_iso_to_orient_dt(start_date)} AND creationDate < {_iso_to_orient_dt(end_date)})}}"
        ".out('POST_HAS_TAG'){class: Tag, as: t}, "
        "{as: po}.out('POST_HAS_CREATOR'){class: Person, as: p} "
        "RETURN po.id AS id, po.content AS content, p.firstName AS first_name, "
        "p.lastName AS last_name, t.name AS name"
    )
    return _coalesce_content(await client.afetch(sql, {}))


async def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:
    """Q-G9 -- comments replying to a post, newest first (REPLY_OF chain).

    ``in('REPLY_OF_POST')`` from the target Post lands on the Comments that reply
    to it; each Comment's creator is reached through ``out('COMMENT_HAS_CREATOR')``.
    The rows sort by native ``creationDate`` descending. Empty ``content`` is
    coalesced to ``None``.
    """
    sql = (
        "SELECT id AS comment_id, content, creationDate AS creation_date, "
        "out('COMMENT_HAS_CREATOR')[0].firstName AS first_name, "
        "out('COMMENT_HAS_CREATOR')[0].lastName AS last_name "
        "FROM (SELECT EXPAND(in('REPLY_OF_POST')) FROM Post WHERE id = :post_id) "
        "ORDER BY creationDate DESC"
    )
    rows = await client.afetch(sql, {"post_id": int(post_id)})
    return _coalesce_content(rows)


QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(
        canonical_id="Q-S1",
        query=(
            "SELECT id, firstName AS first_name, lastName AS last_name, "
            "birthday, creationDate AS creation_date FROM Person WHERE id = :person_id"
        ),
    ),
    "Q-S2": NativeQuery(
        canonical_id="Q-S2",
        query=("SELECT id, firstName AS first_name, lastName AS last_name FROM Person WHERE firstName = :first_name"),
    ),
    "Q-S3": NativeQuery(canonical_id="Q-S3", query=_q_s3),
    "Q-S4": NativeQuery(canonical_id="Q-S4", query=_q_s4),
    "Q-S5": NativeQuery(
        canonical_id="Q-S5",
        query=(
            "SELECT id, creationDate AS creation_date FROM Person ORDER BY creationDate DESC SKIP :offset LIMIT :limit"
        ),
    ),
    "Q-S6": NativeQuery(canonical_id="Q-S6", query=_q_s6),
    "Q-M1": NativeQuery(
        canonical_id="Q-M1",
        query="SELECT id, creationDate AS creation_date FROM Person ORDER BY creationDate DESC LIMIT :limit",
    ),
    "Q-M2": NativeQuery(
        canonical_id="Q-M2",
        query="SELECT id, firstName AS first_name FROM Person ORDER BY firstName LIMIT :limit",
    ),
    "Q-M3": NativeQuery(
        canonical_id="Q-M3",
        query="SELECT DISTINCT(browserUsed) AS browser_used FROM Person",
    ),
    "Q-A1": NativeQuery(
        canonical_id="Q-A1",
        query="SELECT COUNT(*) AS count FROM Person",
    ),
    "Q-A2": NativeQuery(
        canonical_id="Q-A2",
        query="SELECT MAX(creationDate) AS max_creation_date FROM Person",
    ),
    "Q-A3": NativeQuery(
        canonical_id="Q-A3",
        query=(
            "SELECT out('PERSON_IS_LOCATED_IN').out('PLACE_IS_PART_OF')[0].name AS country_name, "
            "COUNT(*) AS person_count "
            "FROM Person GROUP BY country_name"
        ),
    ),
    "Q-A4": NativeQuery(canonical_id="Q-A4", query=_q_a4),
    "Q-A5": NativeQuery(
        canonical_id="Q-A5",
        query=(
            "SELECT id, title, out('HAS_MEMBER').size() AS member_count "
            "FROM Forum ORDER BY member_count DESC, id ASC LIMIT :limit"
        ),
    ),
    "Q-A6": NativeQuery(
        canonical_id="Q-A6",
        query=(
            "SELECT id, name, (in('POST_HAS_TAG').size() + in('COMMENT_HAS_TAG').size()) AS usage_count "
            "FROM Tag ORDER BY usage_count DESC, id ASC LIMIT :limit"
        ),
    ),
    "Q-A7": NativeQuery(
        canonical_id="Q-A7",
        query=(
            "SELECT id, firstName AS first_name, lastName AS last_name, out('KNOWS').size() AS friend_count "
            "FROM Person WHERE out('KNOWS').size() > :threshold ORDER BY friend_count DESC"
        ),
    ),
    "Q-T1": NativeQuery(
        canonical_id="Q-T1",
        query=(
            "SELECT id, firstName AS first_name, lastName AS last_name FROM ("
            "SELECT EXPAND($common) "
            "LET $a = (SELECT EXPAND(out('KNOWS')) FROM Person WHERE id = :person_a_id), "
            "    $b = (SELECT EXPAND(out('KNOWS')) FROM Person WHERE id = :person_b_id), "
            "    $common = INTERSECT($a, $b)"
            ")"
        ),
    ),
    "Q-T2": NativeQuery(
        canonical_id="Q-T2",
        query=(
            "SELECT DISTINCT id, firstName AS first_name, lastName AS last_name FROM ("
            "SELECT EXPAND($u) "
            "LET $creators = (SELECT EXPAND(out('CONTAINER_OF').out('POST_HAS_CREATOR')) "
            "FROM Forum WHERE id = :forum_id), "
            "    $likers = (SELECT EXPAND(out('CONTAINER_OF').in('LIKES_POST')) "
            "FROM Forum WHERE id = :forum_id), "
            "    $u = UNIONALL($creators, $likers)"
            ")"
        ),
    ),
    "Q-T3": NativeQuery(
        canonical_id="Q-T3",
        query=(
            "SELECT id, firstName AS first_name, lastName AS last_name "
            "FROM Person WHERE out('KNOWS').size() = 0"
        ),
    ),
    "Q-G1": NativeQuery(canonical_id="Q-G1", query=_q_g1),
    "Q-G2": NativeQuery(canonical_id="Q-G2", query=_q_g2),
    "Q-G3": NativeQuery(canonical_id="Q-G3", query=_q_g3),
    "Q-G4": NativeQuery(
        canonical_id="Q-G4",
        query=(
            "MATCH {class: Person, as: p, where: (id = :person_id)}"
            ".out('HAS_INTEREST'){class: Tag, as: t}, "
            "{as: t}.in('HAS_INTEREST'){class: Person, as: fof, where: (id <> :person_id)}, "
            "{as: p}.out('KNOWS').out('KNOWS'){as: fof} "
            "RETURN DISTINCT fof.id AS id, fof.firstName AS first_name, "
            "fof.lastName AS last_name, t.name AS shared_tag"
        ),
    ),
    "Q-G5": NativeQuery(
        canonical_id="Q-G5",
        query=(
            "SELECT id, name, type, $depth AS depth FROM ("
            "TRAVERSE out('PLACE_IS_PART_OF') FROM (SELECT FROM Place WHERE id = :place_id) "
            "MAXDEPTH 10"
            ") ORDER BY depth"
        ),
    ),
    "Q-G6": NativeQuery(
        canonical_id="Q-G6",
        query=("SELECT id, title, out('HAS_MEMBER').size() AS member_count FROM Forum ORDER BY member_count DESC"),
    ),
    "Q-G7": NativeQuery(
        canonical_id="Q-G7",
        query=(
            "SELECT inV().id AS id, inV().firstName AS first_name, inV().lastName AS last_name, "
            "creationDate AS friendship_date "
            "FROM (SELECT EXPAND(outE('KNOWS')) FROM Person WHERE id = :person_id)"
        ),
    ),
    "Q-G8": NativeQuery(canonical_id="Q-G8", query=_q_g8),
    "Q-G9": NativeQuery(canonical_id="Q-G9", query=_q_g9),
}
