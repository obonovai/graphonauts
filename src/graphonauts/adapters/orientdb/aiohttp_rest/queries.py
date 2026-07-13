"""OrientDB native-syntax bindings for the HTTP REST client.

The REST ``/command`` endpoint accepts the same OrientDB extended SQL the binary
protocol does, including ``:name`` placeholders bound server-side from the JSON
``parameters`` field. The query set here is therefore identical to the
``aioorient`` binary adapter -- only the transport differs -- so the two files
stay in lockstep and any divergence is a bug.

Temporal handling matches the binary adapter: OrientDB stores ``creationDate`` /
``joinDate`` as native ``DATETIME`` and ``birthday`` as native ``DATE`` (loaded
from the ISO archive), so date-range predicates compare against native
``date(...)`` literals rather than epoch-millisecond integers, and temporal
columns are projected raw for ``base/compare.py`` to fold onto canonical
epoch-milliseconds. The one transport-specific caveat is the JSON wire form of a
returned ``DATETIME``: OrientDB's default serialization truncates it to whole
seconds, so the loader pins the database to an ISO-8601 UTC format at load time
(``ALTER DATABASE DATETIMEFORMAT``, see ``_shared/schema.DATETIME_FORMAT``); the
binary adapters decode the native value and are unaffected.

Empty ``content`` is coalesced to ``None`` (image-only Posts / body-less Comments
carry an empty string in the archive; the reference returns ``null``). ``Q-M2``
(``ORDER BY firstName`` with no index) is the one query OrientDB is not expected
to match and stays the documented exception in the unification matrix.
"""

from datetime import datetime
from typing import Any, cast

from graphonauts.base.queries import NativeQuery


def _iso_to_orient_dt(iso: str) -> str:
    """Render an ISO-8601 timestamp as an OrientDB ``date(...)`` literal in UTC.

    The catalog ships temporal bounds as offset-aware RFC 3339 strings; OrientDB
    stores the temporal columns as native millisecond-precision ``DATETIME``, so
    a range predicate compares against a native datetime, not an epoch integer.
    This parses the offset-aware string, renders its UTC wall-clock components to
    OrientDB's ``yyyy-MM-dd HH:mm:ss.SSS`` shape, and wraps them in ``date()`` so
    the parser materialises a native datetime. ``TZ=UTC`` on the container keeps
    the format-string parse and the stored values in one timezone.
    """
    dt = datetime.fromisoformat(iso)
    stamp = dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return f"date('{stamp}', 'yyyy-MM-dd HH:mm:ss.SSS')"


def _coalesce_content(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Map an empty ``content`` string to ``None`` to match the reference.

    Image-only Posts and body-less Comments carry an empty string in the
    archive; the loader stores it verbatim while the Neo4j reference returns
    ``null``. Folding the falsy value to ``None`` keeps the row multiset
    identical across engines without touching the loader.
    """
    return [{**r, "content": (r.get("content") or None)} for r in rows]


_Q_S4_SQL = "SELECT id, locationIP AS location_ip FROM Person WHERE locationIP LIKE :pattern"

_Q_S6_SQL = "SELECT id, email[0] AS email FROM Person WHERE email[0] LIKE :pattern"


async def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed range scan over ``Post.creationDate`` via REST.

    Ranges over the Post class with half-open ``[start, end)`` bounds spliced in
    as native ``date(...)`` literals, so the ``NOTUNIQUE`` index on
    ``Post.creationDate`` serves the predicate as a range probe. Empty
    ``content`` is coalesced to ``None``.
    """
    sql = (
        "SELECT id, creationDate AS creation_date, content FROM Post "
        f"WHERE creationDate >= {_iso_to_orient_dt(start_date)} "
        f"AND creationDate < {_iso_to_orient_dt(end_date)}"
    )
    return _coalesce_content(await client.afetch(sql, {}))


async def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:
    """Q-S4 -- non-indexed prefix scan over ``Person.locationIP`` via REST.

    Builds the ``LIKE`` pattern client-side and binds it through the JSON
    ``parameters`` field; ``locationIP`` carries no index so the planner
    full-scans the Person class.
    """
    return cast(list[dict[str, Any]], await client.afetch(_Q_S4_SQL, {"pattern": f"{ip_prefix}%"}))


async def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed prefix scan over ``Person.email`` via REST.

    ``Person.email`` is an ``EMBEDDEDLIST STRING``. A bare ``email LIKE`` matches
    the list's string form rather than its elements, so the predicate anchors on
    ``email[0]``: every LDBC address for a person shares the same ``firstName+id``
    local part, so ``email[0] LIKE 'prefix%'`` selects exactly the prefix-matching
    persons and ``email[0]`` is itself a valid matching address. The pattern is
    built client-side.
    """
    return cast(list[dict[str, Any]], await client.afetch(_Q_S6_SQL, {"pattern": f"{email_prefix}%"}))


async def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in a date range via REST.

    Filters Posts by an inclusive ``[start, end]`` window against the native
    ``DATETIME`` column (spliced ``date(...)`` literals), traverses to the
    creator Person, groups by LDBC id, counts Posts, and returns the top-N.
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
    """Q-G1 -- friend-of-friend recent messages (LDBC IS-2) via REST.

    Two LET subqueries chain-traverse ``out('KNOWS').in('POST_HAS_CREATOR')``
    (and the COMMENT variant) to reach the messages each direct friend authored;
    ``UNIONALL`` merges them and the outer SELECT sorts by
    ``(creation_date DESC, content_id DESC)`` for the deterministic top-N. Empty
    ``content`` is coalesced to ``None``.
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
    """Q-G2 -- friends-of-friends forums joined after a date, with post counts (LDBC IC-5) via REST.

    Multi-step because the reference couples membership by a friend-of-friend, a
    join-date filter on that membership edge, and a per-friend post count within
    the same forum -- there is no clean single-statement OrientDB idiom that
    groups an optional count at this scale.

    Step one resolves the friend-of-friend set (``KNOWS`` traversal to depth two,
    deduplicated, seed removed). Step two walks each friend's incoming
    ``HAS_MEMBER`` edges and keeps those whose native ``joinDate`` is strictly
    after the bound, giving the qualifying ``(forum, friend)`` pairs and titles.
    Step three collects the friends' authored Posts with their forum. The counts
    fold in Python: a forum surfaces once it has any qualifying member (count
    zero if those friends authored nothing there), and each Post increments its
    forum only when its ``(forum, creator)`` pair is a qualifying membership.
    Rows sort by post count descending then forum id ascending.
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
    """Q-G3 -- shortest path between two persons via ``shortestPath()`` over REST.

    Resolves the endpoints' RIDs by integer id, calls
    ``shortestPath(<src>, <dst>, 'OUT', 'KNOWS')`` (``OUT`` for the reference's
    directed ``(a)-[:KNOWS*]->(b)`` semantics -- an undirected ``BOTH`` walk would
    find a shorter, wrong path), and maps the intermediate RIDs back to integer
    ids in path order. Endpoints are dropped per the canonical convention.
    Unreachable or unknown endpoints yield zero rows; ``source == target``
    collapses to length zero with no intermediates.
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
    """Q-G8 -- posts with creator and tags in a one-day window (3-way join) via REST.

    A ``MATCH`` pattern anchors on Posts whose native ``creationDate`` falls in
    the half-open ``[start, end)`` window (spliced ``date(...)`` literals), then
    joins each Post to its tags and its creator. A multi-tag Post yields one row
    per tag, matching the reference cardinality. Empty ``content`` is coalesced
    to ``None``.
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
    """Q-G9 -- comments replying to a post, newest first (REPLY_OF chain) via REST.

    ``in('REPLY_OF_POST')`` from the target Post lands on the replying Comments;
    each Comment's creator is reached through ``out('COMMENT_HAS_CREATOR')``. The
    rows sort by native ``creationDate`` descending. Empty ``content`` is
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
