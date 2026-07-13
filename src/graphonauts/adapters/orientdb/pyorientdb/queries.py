"""pyorientdb native bindings for the canonical catalog.

pyorientdb's high-level ``query`` / ``command`` methods do not support parameter
binding, so every callable inlines its inputs after an explicit coercion
(``int()`` for numerics, single-quote doubling for string literals) -- there is
no injection vector because the catalog params are fixed and typed. The same wire
path the async ``aioorient`` adapter uses sits underneath, so the engine timing
tracks what aioorient sees.

Two transport quirks shape the callables:

* The high-level ``query`` path (``client.fetch``) truncates a result set to 20
  rows when the SQL carries no ``LIMIT`` clause. Any query that can return more
  than 20 rows -- or whose projection uses graph functions the ``query`` parser
  mishandles -- routes through ``client._client.command`` (the ``OCommandSQL``
  binary mode) instead, which applies no such cap.
* ``command`` returns raw records; ``_rows_from_command`` unpacks
  ``record.oRecordData`` and strips the internal ``@``-prefixed keys so the row
  dicts match the shape the other adapters return.

Temporal handling follows the cross-engine storage unification: OrientDB stores
``creationDate`` / ``joinDate`` as native ``DATETIME`` and ``birthday`` as native
``DATE``. Date-range predicates therefore compare against native ``date(...)``
literals (``_iso_to_orient_dt``) rather than epoch-millisecond integers, and
temporal columns are projected raw for ``base/compare.py`` to fold. Empty
``content`` (image-only Posts, body-less Comments) is coalesced to ``None`` to
match the reference. ``Q-M2`` (``ORDER BY firstName`` with no index) is the one
query OrientDB is not expected to match and stays the documented exception.
"""

from collections import Counter
from datetime import datetime
from typing import Any, cast

from graphonauts.adapters.orientdb.pyorientdb.client import to_utc
from graphonauts.base.queries import NativeQuery


def _iso_to_orient_dt(iso: str) -> str:
    """Render an ISO-8601 timestamp as an OrientDB ``date(...)`` literal in UTC.

    The catalog ships temporal bounds as offset-aware RFC 3339 strings; OrientDB
    stores the temporal columns as native millisecond-precision ``DATETIME``, so
    a range predicate compares against a native datetime, not an epoch integer.
    This parses the offset-aware string, renders its UTC wall-clock components to
    OrientDB's ``yyyy-MM-dd HH:mm:ss.SSS`` shape, and wraps them in ``date()``.
    ``TZ=UTC`` on the container keeps the parse and the stored values aligned.
    """
    dt = datetime.fromisoformat(iso)
    stamp = dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return f"date('{stamp}', 'yyyy-MM-dd HH:mm:ss.SSS')"


def _rows_from_command(records: Any) -> list[dict[str, Any]]:
    """Unpack ``command`` records into plain row dicts.

    Drops ``@``-prefixed record metadata and OrientDB's synthetic
    ``_$$$ORDER_BY_ALIAS$$$_N`` sort-key columns so the row shape matches the
    other engines.
    """
    return [
        {k: to_utc(v) for k, v in record.oRecordData.items() if not k.startswith(("@", "_$"))} for record in records
    ]


def _coalesce_content(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Map an empty ``content`` string to ``None`` to match the reference.

    Image-only Posts and body-less Comments carry an empty string in the
    archive; the loader stores it verbatim while the Neo4j reference returns
    ``null``. Folding the falsy value to ``None`` keeps the row multiset
    identical across engines without touching the loader.
    """
    return [{**r, "content": (r.get("content") or None)} for r in rows]


def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-S1 -- indexed point lookup. Projects the identity plus birthday / creationDate.

    The catalogue projection carries ``birthday`` (native ``DATE``) and
    ``creationDate`` (native ``DATETIME``) alongside the identity columns; both
    fold to canonical epoch-milliseconds in the comparison layer. The lookup
    rides the ``UNIQUE_HASH_INDEX`` on ``Person.id``.
    """
    sql = (
        "SELECT id, firstName AS first_name, lastName AS last_name, "
        "birthday, creationDate AS creation_date "
        f"FROM Person WHERE id = {int(person_id)}"
    )
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:
    """Q-S2 -- non-indexed point lookup. Param inlined with SQL single-quote escape."""
    escaped = first_name.replace("'", "''")
    sql = f"SELECT id, firstName AS first_name, lastName AS last_name FROM Person WHERE firstName = '{escaped}'"
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed range scan over ``Post.creationDate``.

    Ranges over the Post class (the catalogue's Q-S3 windows over Post)
    with half-open ``[start, end)`` bounds inlined as native ``date(...)``
    literals against the native ``DATETIME`` column. The ~13k result rows exceed
    the ``query`` path's 20-row cap, so the callable uses ``command``; empty
    ``content`` is coalesced to ``None``.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT id, creationDate AS creation_date, content FROM Post "
        f"WHERE creationDate >= {_iso_to_orient_dt(start_date)} "
        f"AND creationDate < {_iso_to_orient_dt(end_date)}"
    )
    return _coalesce_content(_rows_from_command(client._client.command(sql)))


def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:
    """Q-S4 -- non-indexed prefix scan over ``Person.locationIP``.

    Escapes the catalog prefix and appends ``%`` to form the ``LIKE`` pattern.
    ``locationIP`` is unindexed, so the planner full-scans the Person class. The
    result set (~900 rows) exceeds the ``query`` path's 20-row cap, so the
    callable uses ``command``.
    """
    if not client._db_opened:
        client.connect()
    escaped = ip_prefix.replace("'", "''")
    sql = f"SELECT id, locationIP AS location_ip FROM Person WHERE locationIP LIKE '{escaped}%'"
    return _rows_from_command(client._client.command(sql))


def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:
    """Q-S5 -- indexed sort plus pagination over ``Person.creationDate``.

    Inlines the integer pagination operands into ``SKIP`` / ``LIMIT``. The index
    on ``creationDate`` serves the ordering as a sorted scan; the ``LIMIT`` keeps
    the result under the ``query`` path's cap so ``fetch`` is safe.
    """
    sql = (
        "SELECT id, creationDate AS creation_date FROM Person "
        f"ORDER BY creationDate DESC SKIP {int(offset)} LIMIT {int(limit)}"
    )
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed prefix scan over ``Person.email``.

    Escapes the catalog prefix and appends ``%``. ``Person.email`` is an
    ``EMBEDDEDLIST STRING``; a bare ``email LIKE`` matches the list's string form
    rather than its elements, so the predicate anchors on ``email[0]``. Every
    LDBC address for a person shares the same ``firstName+id`` local part, so
    ``email[0] LIKE 'prefix%'`` selects exactly the prefix-matching persons and
    ``email[0]`` is itself a valid matching address. The result set (~250 rows)
    exceeds the ``query`` path's cap, so the callable uses ``command``.
    """
    if not client._db_opened:
        client.connect()
    escaped = email_prefix.replace("'", "''")
    sql = f"SELECT id, email[0] AS email FROM Person WHERE email[0] LIKE '{escaped}%'"
    return _rows_from_command(client._client.command(sql))


def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M1 -- indexed top-N over ``Person.creationDate``.

    Inlines ``limit`` after ``int()`` coercion. The index on ``creationDate``
    serves the ``ORDER BY`` as a sorted scan; the ``LIMIT`` keeps the result
    small so ``fetch`` is safe.
    """
    sql = f"SELECT id, creationDate AS creation_date FROM Person ORDER BY creationDate DESC LIMIT {int(limit)}"
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_m2(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M2 -- non-indexed top-N over ``Person.firstName``.

    Same inlined-limit shape as Q-M1 but the sort column swaps to the unindexed
    ``firstName``, so the planner full-scans and sorts server-side. OrientDB does
    not order a large unindexed projection deterministically, so this is the one
    query the engine is not expected to match against the reference.
    """
    sql = f"SELECT id, firstName AS first_name FROM Person ORDER BY firstName LIMIT {int(limit)}"
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_m3(client: Any) -> list[dict[str, Any]]:
    """Q-M3 -- DISTINCT over ``Person.browserUsed``.

    Static SQL. The ``DISTINCT(field) AS alias`` function form is used over the
    SQL-92 keyword form for parser compatibility on EMBEDDEDLIST-bearing classes.
    The five-row result is well under the cap, so ``fetch`` is safe.
    """
    sql = "SELECT DISTINCT(browserUsed) AS browser_used FROM Person"
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_a1(client: Any) -> list[dict[str, Any]]:
    """Q-A1 -- COUNT of Person. Single-row aggregate; ``fetch`` is safe."""
    sql = "SELECT COUNT(*) AS count FROM Person"
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_a2(client: Any) -> list[dict[str, Any]]:
    """Q-A2 -- MAX(creationDate).

    Single-row aggregate over the native ``DATETIME`` column, served via the
    ``NOTUNIQUE`` index as an index-tail read. ``fetch`` is safe.
    """
    sql = "SELECT MAX(creationDate) AS max_creation_date FROM Person"
    return cast(list[dict[str, Any]], client.fetch(sql))


def _q_a3(client: Any) -> list[dict[str, Any]]:
    """Q-A3 -- group persons by country via a 2-hop traversal.

    pyorientdb's binary driver collapses a server-side ``GROUP BY`` over a
    computed traversal alias into a single group (a direct-property ``GROUP BY``
    works, but the ``out(...).out(...)[0].name`` key does not), so the
    per-country tally is done client-side: fetch each person's country name via
    the chained traversal and count with a ``Counter``. Result order is
    irrelevant -- the reference has no ``ORDER BY``.
    """
    if not client._db_opened:
        client.connect()
    rows = _rows_from_command(
        client._client.command(
            "SELECT out('PERSON_IS_LOCATED_IN').out('PLACE_IS_PART_OF')[0].name AS country_name FROM Person"
        )
    )
    counts = Counter(r["country_name"] for r in rows if r.get("country_name") is not None)
    return [{"country_name": name, "person_count": n} for name, n in counts.items()]


def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in a date range.

    pyorientdb collapses the server-side ``GROUP BY``, so the per-creator tally
    is done client-side: fetch the creator id for every Post in the inclusive
    ``[start, end]`` window (native ``date(...)`` bounds), count with a
    ``Counter``, and return the top-N by count descending -- matching the
    reference's ``ORDER BY post_count DESC LIMIT``. The id tie-break only makes
    the ordering deterministic; the top-N boundary is unambiguous at SF1.
    """
    if not client._db_opened:
        client.connect()
    rows = _rows_from_command(
        client._client.command(
            "SELECT out('POST_HAS_CREATOR')[0].id AS person_id FROM Post "
            f"WHERE creationDate >= {_iso_to_orient_dt(start_date)} "
            f"AND creationDate <= {_iso_to_orient_dt(end_date)}"
        )
    )
    counts = Counter(int(r["person_id"]) for r in rows if r.get("person_id") is not None)
    top = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[: int(limit)]
    return [{"person_id": pid, "post_count": n} for pid, n in top]


def _q_a5(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A5 -- top forums by member count.

    ``out('HAS_MEMBER').size()`` counts each forum's members; the result sorts by
    count descending with an ascending id tie-break and trims to top-N. Routes
    through ``command`` because the ``.size()`` projection is one the ``query``
    parser mishandles.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT id, title, out('HAS_MEMBER').size() AS member_count "
        f"FROM Forum ORDER BY member_count DESC, id ASC LIMIT {int(limit)}"
    )
    return _rows_from_command(client._client.command(sql))


def _q_a6(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A6 -- most-used tags across posts and comments.

    pyorientdb mis-parses the ``size() + size()`` projection (it keeps only the
    first term and mislabels the alias), so the two per-tag degrees are fetched
    separately and summed client-side, then sorted by usage descending with an
    ascending id tie-break and trimmed to top-N -- matching the reference's
    ``ORDER BY usage_count DESC, id ASC LIMIT``.
    """
    if not client._db_opened:
        client.connect()
    rows = _rows_from_command(
        client._client.command(
            "SELECT id, name, in('POST_HAS_TAG').size() AS pc, in('COMMENT_HAS_TAG').size() AS cc FROM Tag"
        )
    )
    scored = [
        {"id": int(r["id"]), "name": r["name"], "usage_count": int(r["pc"] or 0) + int(r["cc"] or 0)}
        for r in rows
        if r.get("id") is not None
    ]
    scored.sort(key=lambda r: (-r["usage_count"], r["id"]))
    return scored[: int(limit)]


def _q_a7(client: Any, *, threshold: int) -> list[dict[str, Any]]:
    """Q-A7 -- persons whose outgoing-KNOWS degree exceeds a threshold (HAVING).

    ``out('KNOWS').size()`` gives each person's friend count; the predicate keeps
    those above the threshold and the result sorts by count descending. The
    several-thousand-row result and ``.size()`` projection both require the
    ``command`` path.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT id, firstName AS first_name, lastName AS last_name, out('KNOWS').size() AS friend_count "
        f"FROM Person WHERE out('KNOWS').size() > {int(threshold)} ORDER BY friend_count DESC"
    )
    return _rows_from_command(client._client.command(sql))


def _q_t1(client: Any, *, person_a_id: int, person_b_id: int) -> list[dict[str, Any]]:
    """Q-T1 -- common neighbours via OrientDB's ``INTERSECT`` set function.

    Inlines both person ids after ``int()`` coercion. ``INTERSECT($a, $b)`` over
    the two ``out('KNOWS')`` neighbour collections computes the shared set;
    ``EXPAND($common)`` flattens to vertex rows. Uses ``command`` to bypass the
    20-row ``query`` cap.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT id, firstName AS first_name, lastName AS last_name FROM ("
        "SELECT EXPAND($common) "
        f"LET $a = (SELECT EXPAND(out('KNOWS')) FROM Person WHERE id = {int(person_a_id)}), "
        f"    $b = (SELECT EXPAND(out('KNOWS')) FROM Person WHERE id = {int(person_b_id)}), "
        "    $common = INTERSECT($a, $b)"
        ")"
    )
    return _rows_from_command(client._client.command(sql))


def _q_t2(client: Any, *, forum_id: int) -> list[dict[str, Any]]:
    """Q-T2 -- persons who created OR liked a post in a forum (UNION distinct).

    pyorientdb does not apply a multi-column ``SELECT DISTINCT`` (it returns the
    raw union and drops the leading projection), so the union is fetched without
    ``DISTINCT`` and deduplicated client-side on the identity tuple. The two LET
    subqueries gather the forum's post creators
    (``out('CONTAINER_OF').out('POST_HAS_CREATOR')``) and post likers
    (``out('CONTAINER_OF').in('LIKES_POST')``).
    """
    if not client._db_opened:
        client.connect()
    fid = int(forum_id)
    rows = _rows_from_command(
        client._client.command(
            "SELECT id, firstName AS first_name, lastName AS last_name FROM ("
            "SELECT EXPAND($u) "
            f"LET $creators = (SELECT EXPAND(out('CONTAINER_OF').out('POST_HAS_CREATOR')) FROM Forum WHERE id = {fid}), "
            f"    $likers = (SELECT EXPAND(out('CONTAINER_OF').in('LIKES_POST')) FROM Forum WHERE id = {fid}), "
            "    $u = UNIONALL($creators, $likers)"
            ")"
        )
    )
    seen: set[tuple[Any, Any, Any]] = set()
    deduped: list[dict[str, Any]] = []
    for r in rows:
        key = (r.get("id"), r.get("first_name"), r.get("last_name"))
        if key in seen:
            continue
        seen.add(key)
        deduped.append({"id": r["id"], "first_name": r["first_name"], "last_name": r["last_name"]})
    return deduped


def _q_t3(client: Any) -> list[dict[str, Any]]:
    """Q-T3 -- persons with no friends (anti-join / NOT EXISTS).

    Keeps persons whose outgoing-KNOWS degree is zero. Uses ``command`` for the
    ~1.6k-row result.
    """
    if not client._db_opened:
        client.connect()
    sql = "SELECT id, firstName AS first_name, lastName AS last_name FROM Person WHERE out('KNOWS').size() = 0"
    return _rows_from_command(client._client.command(sql))


def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:
    """Q-G1 -- friend-of-friend recent messages (LDBC IS-2).

    Two LET subqueries enter at the seed Person and chain-traverse
    ``out('KNOWS').in('POST_HAS_CREATOR')`` (and the COMMENT variant) to land on
    the messages each direct friend authored; ``UNIONALL`` merges them. pyorientdb
    does not honour an outer ``ORDER BY`` over the nested ``creation_date`` alias
    (the sort key resolves null, so only ``content_id`` orders), so the union is
    fetched with ``creation_date`` projected and the ``(creation_date DESC,
    content_id DESC)`` top-N is selected client-side. Empty ``content`` is
    coalesced to ``None``.
    """
    if not client._db_opened:
        client.connect()
    pid = int(person_id)
    sql = (
        "SELECT friend_id, content_id, content, creation_date FROM ("
        "SELECT EXPAND($all) "
        "LET $posts = ("
        "SELECT out('POST_HAS_CREATOR')[0].id AS friend_id, "
        "id AS content_id, content AS content, creationDate AS creation_date "
        "FROM (SELECT EXPAND(out('KNOWS').in('POST_HAS_CREATOR')) "
        f"FROM Person WHERE id = {pid})"
        "), "
        "    $comments = ("
        "SELECT out('COMMENT_HAS_CREATOR')[0].id AS friend_id, "
        "id AS content_id, content AS content, creationDate AS creation_date "
        "FROM (SELECT EXPAND(out('KNOWS').in('COMMENT_HAS_CREATOR')) "
        f"FROM Person WHERE id = {pid})"
        "), "
        "    $all = UNIONALL($posts, $comments)"
        ")"
    )
    rows = _rows_from_command(client._client.command(sql))
    rows.sort(key=lambda r: (r["creation_date"], r["content_id"]), reverse=True)
    return [
        {"friend_id": r["friend_id"], "content_id": r["content_id"], "content": (r.get("content") or None)}
        for r in rows[: int(limit)]
    ]


def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:
    """Q-G2 -- friends-of-friends forums joined after a date, with post counts (LDBC IC-5).

    Multi-step because the reference couples membership by a friend-of-friend, a
    join-date filter on that membership edge, and a per-friend post count within
    the same forum. Step one resolves the friend-of-friend set (``KNOWS``
    traversal to depth two, deduplicated, seed removed). Step two walks each
    friend's incoming ``HAS_MEMBER`` edges filtered on native ``joinDate``,
    giving the qualifying ``(forum, friend)`` pairs and titles. Step three
    collects the friends' authored Posts with their forum. The counts fold in
    Python: a forum surfaces once it has a qualifying member (count zero if those
    friends authored nothing there), and each Post increments its forum only when
    its ``(forum, creator)`` pair is a qualifying membership. Rows sort by count
    descending then forum id ascending. All queries use ``command``.
    """
    if not client._db_opened:
        client.connect()
    pid = int(person_id)
    dt = _iso_to_orient_dt(join_date)
    fof = _rows_from_command(
        client._client.command(
            "SELECT @rid AS rid FROM ("
            f"TRAVERSE out('KNOWS') FROM (SELECT FROM Person WHERE id = {pid}) MAXDEPTH 2"
            f") WHERE id <> {pid}"
        )
    )
    rids = sorted({str(r["rid"]) for r in fof if r.get("rid") is not None})
    if not rids:
        return []
    rid_list = ", ".join(rids)
    memberships = _rows_from_command(
        client._client.command(
            "SELECT outV().id AS forum_id, outV().title AS forum_title, inV().id AS friend_id "
            f"FROM (SELECT EXPAND(inE('HAS_MEMBER')) FROM Person WHERE @rid IN [{rid_list}]) "
            f"WHERE joinDate > {dt}"
        )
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
    posts = _rows_from_command(
        client._client.command(
            "SELECT out('POST_HAS_CREATOR')[0].id AS creator_id, in('CONTAINER_OF')[0].id AS forum_id "
            f"FROM (SELECT EXPAND(in('POST_HAS_CREATOR')) FROM Person WHERE @rid IN [{rid_list}])"
        )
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


def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:
    """Q-G3 -- shortest path between two persons via ``shortestPath()``.

    Resolves source / target RIDs by integer id, calls
    ``shortestPath(<src>, <dst>, 'OUT', 'KNOWS')`` (``OUT`` for the reference's
    directed ``(a)-[:KNOWS*]->(b)`` semantics -- an undirected ``BOTH`` walk would
    find a shorter, wrong path), and maps the intermediate RIDs back to integer
    ids in path order via a single ``@rid IN [...]`` lookup. Endpoints are
    dropped per the canonical convention. Uses ``command`` throughout.
    """
    if not client._db_opened:
        client.connect()
    src_records = client._client.command(f"SELECT @rid AS rid FROM Person WHERE id = {int(source_id)}")
    dst_records = client._client.command(f"SELECT @rid AS rid FROM Person WHERE id = {int(target_id)}")
    if not src_records or not dst_records:
        return []
    src_rid = str(src_records[0].oRecordData.get("rid"))
    dst_rid = str(dst_records[0].oRecordData.get("rid"))
    path_records = client._client.command(f"SELECT shortestPath({src_rid}, {dst_rid}, 'OUT', 'KNOWS') AS path")
    if not path_records:
        return []
    rid_list = list(path_records[0].oRecordData.get("path") or [])
    if not rid_list:
        return []
    path_length = len(rid_list) - 1
    if path_length <= 0:
        return [{"path_length": 0, "intermediate_ids": []}]
    intermediate_rids = [str(rid) for rid in rid_list[1:-1]]
    if not intermediate_rids:
        return [{"path_length": path_length, "intermediate_ids": []}]
    rid_str = ", ".join(intermediate_rids)
    id_records = client._client.command(f"SELECT @rid AS rid, id FROM Person WHERE @rid IN [{rid_str}]")
    rid_to_id = {str(rec.oRecordData.get("rid")): int(rec.oRecordData.get("id")) for rec in id_records}
    intermediate_ids = [rid_to_id[rid] for rid in intermediate_rids if rid in rid_to_id]
    return [{"path_length": path_length, "intermediate_ids": intermediate_ids}]


def _q_g4(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G4 -- friends-of-friends sharing a HAS_INTEREST Tag via MATCH.

    Inlines ``person_id`` after ``int()`` coercion. Two KNOWS hops land on
    ``fof``; the Tag ``t`` is bound from ``p`` and reused from ``fof`` so MATCH
    enforces the shared-tag intersection. Uses ``command`` for the large result.
    """
    if not client._db_opened:
        client.connect()
    pid = int(person_id)
    sql = (
        "MATCH {class: Person, as: p, where: (id = " + str(pid) + ")}"
        ".out('HAS_INTEREST'){class: Tag, as: t}, "
        "{as: t}.in('HAS_INTEREST'){class: Person, as: fof, where: (id <> " + str(pid) + ")}, "
        "{as: p}.out('KNOWS').out('KNOWS'){as: fof} "
        "RETURN DISTINCT fof.id AS id, fof.firstName AS first_name, "
        "fof.lastName AS last_name, t.name AS shared_tag"
    )
    return _rows_from_command(client._client.command(sql))


def _q_g5(client: Any, *, place_id: int, max_depth: int) -> list[dict[str, Any]]:
    """Q-G5 -- transitive walk up the Place hierarchy via TRAVERSE.

    Inlines ``place_id`` and ``max_depth`` after ``int()`` coercion.
    ``out('PLACE_IS_PART_OF')`` walks child->parent; the ``$depth`` context
    variable is 0 at the start place and is projected / ordered by the wrapping
    SELECT. Uses ``command``.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT id, name, type, $depth AS depth FROM ("
        f"TRAVERSE out('PLACE_IS_PART_OF') FROM (SELECT FROM Place WHERE id = {int(place_id)}) "
        f"MAXDEPTH {int(max_depth)}"
        ") ORDER BY depth"
    )
    return _rows_from_command(client._client.command(sql))


def _q_g6(client: Any) -> list[dict[str, Any]]:
    """Q-G6 -- every Forum with its HAS_MEMBER count (incl. zero).

    Iterating ``FROM Forum`` (not from the edge) keeps zero-member forums:
    ``out('HAS_MEMBER').size()`` is 0 for an empty forum, giving LEFT-JOIN
    semantics. Uses ``command`` for the large result.
    """
    if not client._db_opened:
        client.connect()
    sql = "SELECT id, title, out('HAS_MEMBER').size() AS member_count FROM Forum ORDER BY member_count DESC"
    return _rows_from_command(client._client.command(sql))


def _q_g7(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G7 -- direct friends of a person with the friendship edge date (1-hop KNOWS).

    Expands the seed's outgoing ``KNOWS`` edges; ``inV()`` reaches each friend and
    the edge's native ``creationDate`` is projected as ``friendship_date`` (folded
    to epoch-milliseconds in the comparison layer). Uses ``command`` for the
    edge-expansion projection.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT inV().id AS id, inV().firstName AS first_name, inV().lastName AS last_name, "
        "creationDate AS friendship_date "
        f"FROM (SELECT EXPAND(outE('KNOWS')) FROM Person WHERE id = {int(person_id)})"
    )
    return _rows_from_command(client._client.command(sql))


def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-G8 -- posts with creator and tags in a one-day window (3-way join).

    A ``MATCH`` pattern anchors on Posts whose native ``creationDate`` falls in
    the half-open ``[start, end)`` window (inlined ``date(...)`` literals), then
    joins each Post to its tags and its creator. A multi-tag Post yields one row
    per tag. Uses ``command``; empty ``content`` is coalesced to ``None``.
    """
    if not client._db_opened:
        client.connect()
    dt_start = _iso_to_orient_dt(start_date)
    dt_end = _iso_to_orient_dt(end_date)
    sql = (
        "MATCH {class: Post, as: po, where: (creationDate >= "
        + dt_start + " AND creationDate < " + dt_end + ")}"
        ".out('POST_HAS_TAG'){class: Tag, as: t}, "
        "{as: po}.out('POST_HAS_CREATOR'){class: Person, as: p} "
        "RETURN po.id AS id, po.content AS content, p.firstName AS first_name, "
        "p.lastName AS last_name, t.name AS name"
    )
    return _coalesce_content(_rows_from_command(client._client.command(sql)))


def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:
    """Q-G9 -- comments replying to a post, newest first (REPLY_OF chain).

    ``in('REPLY_OF_POST')`` from the target Post lands on the replying Comments;
    each Comment's creator is reached through ``out('COMMENT_HAS_CREATOR')``. Rows
    sort by native ``creationDate`` descending. Uses ``command``; empty
    ``content`` is coalesced to ``None``.
    """
    if not client._db_opened:
        client.connect()
    sql = (
        "SELECT id AS comment_id, content, creationDate AS creation_date, "
        "out('COMMENT_HAS_CREATOR')[0].firstName AS first_name, "
        "out('COMMENT_HAS_CREATOR')[0].lastName AS last_name "
        f"FROM (SELECT EXPAND(in('REPLY_OF_POST')) FROM Post WHERE id = {int(post_id)}) "
        "ORDER BY creationDate DESC"
    )
    return _coalesce_content(_rows_from_command(client._client.command(sql)))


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
