"""pydgraph sync native bindings -- DQL callable, identical shape to async.

Same DQL strings the async adapter inlines, same client-side inlining of
the canonical params (forced by pydgraph's variable wire format being
``dict[str, str]``). Only the client surface differs: sync ``txn.query`` /
``txn.discard`` and ``client.fetch`` / ``client.connect`` in place of the
awaited variants. See the ``pydgraph_async`` sibling for the full
per-query design rationale (bare predicate names, temporal folding, empty
``content`` coalescing, edge facets for Q-G2 / Q-G7, the client-side Q-S2
scan, and the year-bucket sort / reverse-edge-facet risks).
"""

import json
from collections import Counter
from typing import Any, cast

from graphonauts.base.queries import NativeQuery
from graphonauts.base.temporal import iso_to_epoch_ms


def _prefix_upper_bound(prefix: str) -> str:
    """Compute the half-open upper bound for a prefix range scan.

    Same helper as the async sibling; see that file for the
    half-open-range rationale. Inlined here so the sync queries.py has no
    cross-module import on the async sibling.
    """
    return prefix[:-1] + chr(ord(prefix[-1]) + 1)


def _facet(obj: dict[str, Any], facet_name: str) -> Any:
    """Read an edge facet inlined into a child object (suffix ``|<facet>``).

    Same helper as the async sibling; Dgraph inlines a uid-edge facet into
    each child under a key whose prefix (alias / predicate / ``~pred``)
    varies, so it is located by suffix.
    """
    suffix = f"|{facet_name}"
    for key, value in obj.items():
        if key.endswith(suffix):
            return value
    return None


def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-S1 -- indexed point lookup by LDBC numeric id under the Person type.

    Projects ``id, first_name, last_name, birthday, creation_date`` (bare
    predicate names). Sync sibling of the async ``_q_s1``.
    """
    dql = (
        "{ q(func: eq(ldbc_id, "
        f"{int(person_id)}"
        ")) @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "birthday creation_date: creationDate "
        "} }"
    )
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:
    """Q-S2 -- non-indexed scan over ``firstName``, filtered client-side.

    Dgraph requires an index for ``eq`` even inside ``@filter`` and
    ``firstName`` is deliberately unindexed, so the equality runs in Python
    over the enumerated Person set -- the non-indexed scan path. Sync
    sibling of the async ``_q_s2``.
    """
    dql = "{ q(func: type(Person)) { id: ldbc_id first_name: firstName last_name: lastName } }"
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    return [row for row in raw if row.get("first_name") == first_name]


def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed range scan over ``Post.creationDate`` (half-open range).

    Repointed to Post, half-open ``ge(start) AND lt(end)``, empty
    ``content`` coalesced to ``None``. Sync sibling of the async ``_q_s3``.
    """
    start_literal = json.dumps(start_date)
    end_literal = json.dumps(end_date)
    dql = (
        "{ q(func: type(Post)) "
        f"@filter(ge(creationDate, {start_literal}) AND lt(creationDate, {end_literal})) "
        "{ id: ldbc_id creation_date: creationDate content } }"
    )
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    return [
        {"id": row.get("id"), "creation_date": row.get("creation_date"), "content": row.get("content")}
        for row in raw
    ]


def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:
    """Q-S5 -- indexed sort plus pagination over ``creationDate`` (sync sibling).

    Root-function ``(orderdesc: creationDate, first: <limit>, offset:
    <offset>)``; year-bucket coarseness caveat applies. See async ``_q_s5``.
    """
    dql = (
        "{ q(func: type(Person), orderdesc: creationDate, first: "
        f"{int(limit)}, offset: {int(offset)}"
        ") { id: ldbc_id creation_date: creationDate } }"
    )
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed prefix scan over ``Person.email`` (sync sibling).

    Half-open range ``ge(email, prefix) AND lt(email, upper)`` against the
    ``@index(exact)`` token; ``email`` is an unordered set, so the ``min`` of
    the prefixed candidates per person is projected to reproduce the same
    deterministic representative the reference engines return. See async
    ``_q_s6``.
    """
    upper = _prefix_upper_bound(email_prefix)
    prefix_literal = json.dumps(email_prefix)
    upper_literal = json.dumps(upper)
    dql = (
        "{ q(func: ge(email, "
        f"{prefix_literal}"
        ")) @filter(lt(email, "
        f"{upper_literal}"
        ") AND type(Person)) { id: ldbc_id email } }"
    )
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    return [
        {"id": row["id"], "email": min((e for e in row.get("email", []) if e.startswith(email_prefix)), default="")}
        for row in raw
    ]


def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M1 -- indexed top-N over ``Person.creationDate`` (sync sibling).

    Root-function ``(orderdesc: creationDate, first: <limit>)``; year-bucket
    coarseness caveat applies. See async ``_q_m1``.
    """
    dql = (
        "{ q(func: type(Person), orderdesc: creationDate, first: "
        f"{int(limit)}"
        ") { id: ldbc_id creation_date: creationDate } }"
    )
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_m3(client: Any) -> list[dict[str, Any]]:
    """Q-M3 -- DISTINCT over ``Person.browserUsed`` via ``@groupby`` (sync sibling).

    The response unwrap drops the required ``count(uid)`` column. See async
    ``_q_m3``.
    """
    dql = "{ q(func: type(Person)) @groupby(browser_used: browserUsed) { count(uid) } }"
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    if not raw:
        return []
    groups = raw[0].get("@groupby", [])
    return [{"browser_used": group.get("browser_used", "")} for group in groups]


def _q_a1(client: Any) -> list[dict[str, Any]]:
    """Q-A1 -- COUNT of Person via DQL ``count(uid)`` (sync sibling). See async ``_q_a1``."""
    dql = "{ q(func: type(Person)) { count(uid) } }"
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_a2(client: Any) -> list[dict[str, Any]]:
    """Q-A2 -- MAX(creationDate) via value-variable + aggregate (sync sibling). See async ``_q_a2``."""
    dql = "{ var(func: type(Person)) { d as creationDate } q() { max_creation_date: max(val(d)) } }"
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_a3(client: Any) -> list[dict[str, Any]]:
    """Q-A3 -- group persons by country via inverted traversal (sync sibling). See async ``_q_a3``."""
    dql = (
        '{ var(func: type(Place)) @filter(eq(type_label, "country")) { '
        "~place_is_part_of { city_persons as count(~person_is_located_in) } "
        "country_persons as sum(val(city_persons)) "
        "} "
        'q(func: type(Place)) @filter(eq(type_label, "country")) { '
        "country_name: name person_count: val(country_persons) "
        "} }"
    )
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in date range (sync sibling). See async ``_q_a4``."""
    start_literal = json.dumps(start_date)
    end_literal = json.dumps(end_date)
    dql = (
        "{ persons as var(func: type(Person)) { "
        f"pc as count(~post_has_creator @filter(type(Post) AND between(creationDate, {start_literal}, {end_literal}))) "
        "} "
        "q(func: uid(persons), orderdesc: val(pc), first: "
        f"{int(limit)}"
        ") { person_id: ldbc_id post_count: val(pc) } }"
    )
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_a5(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A5 -- top forums by member count (sync sibling). See async ``_q_a5``."""
    dql = "{ q(func: type(Forum)) { id: ldbc_id title member_count: count(has_member) } }"
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    rows = [
        {"id": r.get("id"), "title": r.get("title"), "member_count": r.get("member_count", 0) or 0}
        for r in raw
    ]
    rows.sort(key=lambda r: (-cast(int, r["member_count"]), cast(int, r["id"])))
    return rows[: int(limit)]


def _q_a6(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A6 -- most-used tags across posts + comments (sync sibling). See async ``_q_a6``."""
    dql = (
        "{ q(func: type(Tag)) { "
        "id: ldbc_id name "
        "post_count: count(~post_has_tag) "
        "comment_count: count(~comment_has_tag) "
        "} }"
    )
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    rows = [
        {
            "id": r.get("id"),
            "name": r.get("name"),
            "usage_count": (r.get("post_count", 0) or 0) + (r.get("comment_count", 0) or 0),
        }
        for r in raw
    ]
    rows.sort(key=lambda r: (-cast(int, r["usage_count"]), cast(int, r["id"])))
    return rows[: int(limit)]


def _q_a7(client: Any, *, threshold: int) -> list[dict[str, Any]]:
    """Q-A7 -- persons with more than N friends, HAVING-style (sync sibling).

    Value-variable form (``fc as count(knows)`` in a ``var`` block, filtered
    ``gt(val(fc), N)``) to avoid the ``@count`` index that
    ``@filter(gt(count(knows), N))`` would require. See async ``_q_a7``.
    """
    dql = (
        "{ persons as var(func: type(Person)) { fc as count(knows) } "
        "q(func: uid(persons), orderdesc: val(fc)) @filter(gt(val(fc), "
        f"{int(threshold)}"
        ")) { id: ldbc_id first_name: firstName last_name: lastName friend_count: val(fc) } }"
    )
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_t1(client: Any, *, person_a_id: int, person_b_id: int) -> list[dict[str, Any]]:
    """Q-T1 -- common neighbours via two-block DQL + client-side intersection (sync sibling).

    Bare predicate names; forward directed ``knows``. See async ``_q_t1``.
    """
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"a(func: eq(ldbc_id, {int(person_a_id)})) @filter(type(Person)) {{ "
        "knows @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "} "
        "} "
        f"b(func: eq(ldbc_id, {int(person_b_id)})) @filter(type(Person)) {{ "
        "knows @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    a_persons = payload.get("a", []) or []
    b_persons = payload.get("b", []) or []
    a_neighbors: dict[Any, dict[str, Any]] = {p["id"]: p for person in a_persons for p in (person.get("knows") or [])}
    b_ids: set[Any] = {p["id"] for person in b_persons for p in (person.get("knows") or [])}
    return [a_neighbors[nid] for nid in a_neighbors if nid in b_ids]


def _q_t2(client: Any, *, forum_id: int) -> list[dict[str, Any]]:
    """Q-T2 -- persons who created OR liked a post in a forum (sync sibling). See async ``_q_t2``."""
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"q(func: eq(ldbc_id, {int(forum_id)})) @filter(type(Forum)) {{ "
        "container_of @filter(type(Post)) { "
        "creators: post_has_creator @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "} "
        "likers: ~likes_post @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "} "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    persons: dict[Any, dict[str, Any]] = {}
    for forum in payload.get("q", []) or []:
        for post in forum.get("container_of", []) or []:
            for person in (post.get("creators") or []) + (post.get("likers") or []):
                persons.setdefault(
                    person["id"],
                    {
                        "id": person["id"],
                        "first_name": person.get("first_name"),
                        "last_name": person.get("last_name"),
                    },
                )
    return list(persons.values())


def _q_t3(client: Any) -> list[dict[str, Any]]:
    """Q-T3 -- persons with no friends (sync sibling). See async ``_q_t3``."""
    dql = "{ q(func: type(Person)) @filter(NOT has(knows)) { id: ldbc_id first_name: firstName last_name: lastName } }"
    return cast(list[dict[str, Any]], client.fetch(dql))


def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:
    """Q-G1 -- friend-of-friend recent messages via nested DQL traversal (sync sibling).

    Missing ``content`` kept as ``None``; year-bucket coarseness caveat
    applies to the per-friend ``orderdesc``. See async ``_q_g1``.
    """
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"q(func: eq(ldbc_id, {int(person_id)})) @filter(type(Person)) {{ "
        "knows @filter(type(Person)) { "
        "friend_id: ldbc_id "
        f"posts: ~post_has_creator (orderdesc: creationDate, first: {int(limit)}) @filter(type(Post)) {{ "
        "content_id: ldbc_id content creation_date: creationDate "
        "} "
        f"comments: ~comment_has_creator (orderdesc: creationDate, first: {int(limit)}) @filter(type(Comment)) {{ "
        "content_id: ldbc_id content creation_date: creationDate "
        "} "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    items: list[dict[str, Any]] = []
    for person in payload.get("q", []) or []:
        for friend in person.get("knows", []) or []:
            friend_id = friend.get("friend_id")
            items.extend(
                {
                    "friend_id": friend_id,
                    "content_id": post.get("content_id"),
                    "content": post.get("content"),
                    "creation_date": post.get("creation_date", ""),
                }
                for post in friend.get("posts", []) or []
            )
            items.extend(
                {
                    "friend_id": friend_id,
                    "content_id": comment.get("content_id"),
                    "content": comment.get("content"),
                    "creation_date": comment.get("creation_date", ""),
                }
                for comment in friend.get("comments", []) or []
            )
    items.sort(key=lambda r: (r["creation_date"], r["content_id"] or 0), reverse=True)
    return [
        {"friend_id": r["friend_id"], "content_id": r["content_id"], "content": r["content"]}
        for r in items[: int(limit)]
    ]


def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:
    """Q-G2 -- LDBC IC-5: FoF forums joined after a date + post counts (sync sibling).

    Reads the ``joinDate`` facet through the reverse ``~has_member`` edge
    (risk area). See async ``_q_g2`` for the full assembly rationale.
    """
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"var(func: eq(ldbc_id, {int(person_id)})) @filter(type(Person)) {{ "
        "f1 as knows @filter(type(Person)) { f2 as knows @filter(type(Person)) } "
        "} "
        f"friends(func: uid(f1, f2)) @filter(type(Person) AND NOT eq(ldbc_id, {int(person_id)})) {{ "
        "friend_id: ldbc_id "
        "memberships: ~has_member @facets(joinDate) @filter(type(Forum)) { "
        "m_forum_id: ldbc_id m_forum_title: title "
        "} "
        "authored: ~post_has_creator @filter(type(Post)) { "
        "p_forum: ~container_of @filter(type(Forum)) { p_forum_id: ldbc_id } "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    threshold_ms = iso_to_epoch_ms(join_date)
    forum_agg: dict[Any, dict[str, Any]] = {}
    for friend in payload.get("friends", []) or []:
        post_counts: Counter[Any] = Counter()
        for post in friend.get("authored", []) or []:
            for forum in post.get("p_forum", []) or []:
                fid = forum.get("p_forum_id")
                if fid is not None:
                    post_counts[fid] += 1
        for membership in friend.get("memberships", []) or []:
            join_facet = _facet(membership, "joinDate")
            if join_facet is None or iso_to_epoch_ms(join_facet) <= threshold_ms:
                continue
            fid = membership.get("m_forum_id")
            agg = forum_agg.setdefault(
                fid, {"forum_id": fid, "forum_title": membership.get("m_forum_title"), "post_count": 0}
            )
            agg["post_count"] += post_counts.get(fid, 0)
    rows = list(forum_agg.values())
    rows.sort(key=lambda r: (-cast(int, r["post_count"]), cast(int, r["forum_id"])))
    return rows


def _shortest_path_uids(path_node: dict[str, Any]) -> list[str]:
    """Walk a ``_path_`` entry into its ordered list of vertex uids.

    Descend the nested chain Dgraph returns for a shortest path -- following
    whichever child is itself an object -- collecting each level's internal
    ``uid`` source-to-target. See async sibling.
    """
    uids: list[str] = []
    node: Any = path_node
    while isinstance(node, dict):
        uid = node.get("uid")
        if isinstance(uid, str):
            uids.append(uid)
        nxt: Any = None
        for key, value in node.items():
            if key in ("uid", "_weight_"):
                continue
            if isinstance(value, dict):
                nxt = value
                break
        node = nxt
    return uids


def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:
    """Q-G3 -- shortest path between two persons via DQL ``shortest`` block (sync sibling).

    The ordered path is read from the response's ``_path_`` structure (not the
    unreliable ``uid(path)`` set, which silently drops vertices); its internal
    uids are then resolved to ``ldbc_id`` in a second read before the endpoints
    are dropped to leave the intermediates. See async ``_q_g3``.
    """
    if client._client is None:
        client.connect()
    if int(source_id) == int(target_id):
        return [{"path_length": 0, "intermediate_ids": []}]
    dql = (
        "{ "
        f"src as var(func: eq(ldbc_id, {int(source_id)})) @filter(type(Person)) {{ }} "
        f"dst as var(func: eq(ldbc_id, {int(target_id)})) @filter(type(Person)) {{ }} "
        "path as shortest(from: uid(src), to: uid(dst), depth: 10) { "
        "knows @filter(type(Person)) "
        "} "
        "result(func: uid(path)) @filter(type(Person)) { uid } "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    paths = json.loads(res.json).get("_path_") or []
    if not paths:
        return []
    ordered_uids = _shortest_path_uids(paths[0])
    if len(ordered_uids) < 2:
        return []
    uid_list = ", ".join(ordered_uids)
    map_dql = f"{{ nodes(func: uid({uid_list})) {{ uid ldbc_id }} }}"
    txn2 = client._client.txn(read_only=True)
    try:
        res2 = txn2.query(map_dql)
    finally:
        txn2.discard()
    uid_to_ldbc = {
        node["uid"]: int(node["ldbc_id"])
        for node in json.loads(res2.json).get("nodes", [])
        if "uid" in node and "ldbc_id" in node
    }
    id_list = [uid_to_ldbc[u] for u in ordered_uids if u in uid_to_ldbc]
    if len(id_list) != len(ordered_uids):
        return []
    return [{"path_length": len(id_list) - 1, "intermediate_ids": id_list[1:-1]}]


def _q_g4(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G4 -- friends-of-friends sharing a HAS_INTEREST Tag with the seed (sync sibling). See async ``_q_g4``."""
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"q(func: eq(ldbc_id, {int(person_id)})) @filter(type(Person)) {{ "
        "source_tags: has_interest @filter(type(Tag)) { tag_id: ldbc_id tag_name: name } "
        "knows @filter(type(Person)) { "
        "knows @filter(type(Person)) { "
        "fof_id: ldbc_id first_name: firstName last_name: lastName "
        "fof_tags: has_interest @filter(type(Tag)) { tag_id: ldbc_id tag_name: name } "
        "} "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    rows: dict[tuple[Any, Any], dict[str, Any]] = {}
    for person in payload.get("q", []) or []:
        source_tags = {t.get("tag_id"): t.get("tag_name") for t in (person.get("source_tags") or [])}
        for friend in person.get("knows", []) or []:
            for fof in friend.get("knows", []) or []:
                fof_id = fof.get("fof_id")
                if fof_id == int(person_id):
                    continue
                for tag in fof.get("fof_tags") or []:
                    tid = tag.get("tag_id")
                    if tid in source_tags:
                        shared = source_tags[tid]
                        key = (fof_id, shared)
                        if key not in rows:
                            rows[key] = {
                                "id": fof_id,
                                "first_name": fof.get("first_name"),
                                "last_name": fof.get("last_name"),
                                "shared_tag": shared,
                            }
    return list(rows.values())


def _q_g5(client: Any, *, place_id: int, max_depth: int) -> list[dict[str, Any]]:
    """Q-G5 -- transitive walk UP the Place ``place_is_part_of`` hierarchy (sync sibling). See async ``_q_g5``."""
    dql = (
        "{ "
        f"start as var(func: eq(ldbc_id, {int(place_id)})) @filter(type(Place)) {{ }} "
        f"q(func: uid(start)) @recurse(depth: {int(max_depth) + 1}, loop: false) {{ "
        "ldbc_id name type_label place_is_part_of "
        "} "
        "}"
    )
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    out: list[dict[str, Any]] = []
    stack: list[tuple[dict[str, Any], int]] = [(node, 0) for node in raw]
    while stack:
        node, depth = stack.pop()
        out.append(
            {
                "id": node.get("ldbc_id"),
                "name": node.get("name"),
                "type": node.get("type_label"),
                "depth": depth,
            }
        )
        stack.extend((parent, depth + 1) for parent in node.get("place_is_part_of") or [])
    out.sort(key=lambda r: cast(int, r["depth"]))
    return out


def _q_g6(client: Any) -> list[dict[str, Any]]:
    """Q-G6 -- every Forum with its HAS_MEMBER count, zero-member forums kept (sync sibling). See async ``_q_g6``."""
    dql = "{ q(func: type(Forum)) { id: ldbc_id title member_count: count(has_member) } }"
    raw = cast(list[dict[str, Any]], client.fetch(dql))
    rows = [{"id": r.get("id"), "title": r.get("title"), "member_count": r.get("member_count", 0) or 0} for r in raw]
    rows.sort(key=lambda r: cast(int, r["member_count"]), reverse=True)
    return rows


def _q_g7(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G7 -- direct friends of a person with the friendship date (sync sibling).

    Reads the ``creationDate`` facet off the ``knows`` edge as
    ``friendship_date``. See async ``_q_g7``.
    """
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"q(func: eq(ldbc_id, {int(person_id)})) @filter(type(Person)) {{ "
        "friends: knows @facets(creationDate) @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    rows: list[dict[str, Any]] = []
    for person in payload.get("q", []) or []:
        rows.extend(
            {
                "id": friend.get("id"),
                "first_name": friend.get("first_name"),
                "last_name": friend.get("last_name"),
                "friendship_date": _facet(friend, "creationDate"),
            }
            for friend in person.get("friends", []) or []
        )
    return rows


def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-G8 -- posts with creator and tags in a one-day window (sync sibling).

    Half-open date range; flattened to one row per (post × creator × tag);
    missing ``content`` coalesced to ``None``. See async ``_q_g8``.
    """
    if client._client is None:
        client.connect()
    start_literal = json.dumps(start_date)
    end_literal = json.dumps(end_date)
    dql = (
        "{ "
        "q(func: type(Post)) "
        f"@filter(ge(creationDate, {start_literal}) AND lt(creationDate, {end_literal})) {{ "
        "id: ldbc_id content "
        "creators: post_has_creator @filter(type(Person)) { first_name: firstName last_name: lastName } "
        "tags: post_has_tag @filter(type(Tag)) { name } "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    rows: list[dict[str, Any]] = []
    for post in payload.get("q", []) or []:
        content = post.get("content")
        for creator in post.get("creators", []) or []:
            rows.extend(
                {
                    "id": post.get("id"),
                    "content": content,
                    "first_name": creator.get("first_name"),
                    "last_name": creator.get("last_name"),
                    "name": tag.get("name"),
                }
                for tag in post.get("tags", []) or []
            )
    return rows


def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:
    """Q-G9 -- comments replying to a post, with creators (sync sibling).

    Reverse ``~reply_of_post`` from the Post; flattened to one row per
    (comment × creator); sorted by ``creation_date`` descending. See async
    ``_q_g9``.
    """
    if client._client is None:
        client.connect()
    dql = (
        "{ "
        f"q(func: eq(ldbc_id, {int(post_id)})) @filter(type(Post)) {{ "
        "replies: ~reply_of_post @filter(type(Comment)) { "
        "comment_id: ldbc_id content creation_date: creationDate "
        "creators: comment_has_creator @filter(type(Person)) { first_name: firstName last_name: lastName } "
        "} "
        "} "
        "}"
    )
    txn = client._client.txn(read_only=True)
    try:
        res = txn.query(dql)
    finally:
        txn.discard()
    payload = json.loads(res.json)
    rows: list[dict[str, Any]] = []
    for post in payload.get("q", []) or []:
        for comment in post.get("replies", []) or []:
            rows.extend(
                {
                    "comment_id": comment.get("comment_id"),
                    "content": comment.get("content"),
                    "creation_date": comment.get("creation_date"),
                    "first_name": creator.get("first_name"),
                    "last_name": creator.get("last_name"),
                }
                for creator in comment.get("creators", []) or []
            )
    rows.sort(key=lambda r: r["creation_date"] or "", reverse=True)
    return rows


QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(canonical_id="Q-S1", query=_q_s1),
    "Q-S2": NativeQuery(canonical_id="Q-S2", query=_q_s2),
    "Q-S3": NativeQuery(canonical_id="Q-S3", query=_q_s3),
    "Q-S5": NativeQuery(canonical_id="Q-S5", query=_q_s5),
    "Q-S6": NativeQuery(canonical_id="Q-S6", query=_q_s6),
    "Q-M1": NativeQuery(canonical_id="Q-M1", query=_q_m1),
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
