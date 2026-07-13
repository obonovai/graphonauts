"""Dgraph native-syntax bindings (DQL via pydgraph async).

Dgraph's identity model differs from the property-graph engines in
ways that make a plain parameterised DQL string awkward. The schema
stores every entity's LDBC numeric id on the ``ldbc_id`` predicate
(one shared predicate across all types; the ``@filter(type(<Type>))``
annotation constrains which type's ``ldbc_id`` participates). The
``ldbc_id`` predicate carries ``@index(int)``, so ``eq(ldbc_id, N)``
resolves through the integer index rather than scanning. The Dgraph
variable wire format (per the ``api.Request`` protobuf) is
``map<string, string>`` -- numeric values must be stringified by the
caller -- and a parameterised DQL query needs an explicit variable
type declaration in the query header. Every query here therefore
lands as a Python callable that inlines the canonical params into a
fixed DQL string.

Reconciliation notes:

* **Predicate names are bare** (``firstName`` / ``lastName``), matching
  what the loader emits (``load.py::_emit_person`` writes ``<firstName>``
  triples). The earlier ``Person.firstName`` form referenced a predicate
  that does not exist in the loaded data, so Q-S1 / Q-S2 / Q-T1 returned
  null names (and Q-S2 matched nothing). Fixed here.
* **Temporals project raw.** Dgraph returns ``datetime`` predicates and
  DATETIME edge facets as RFC-3339 strings; ``base/compare.py`` folds
  those onto integer epoch-ms exactly like Neo4j's ``.epochMillis``, so
  no client-side conversion is needed for equivalence.
* **Empty text is coalesced to ``None``.** ``load.py::_str_triple`` drops
  empty strings, so an image-only Post carries no ``content`` predicate
  and Dgraph omits the key. The reference surfaces those as ``null``; the
  content-bearing projections (Q-S3, Q-G1, Q-G8, Q-G9) therefore coalesce
  a missing ``content`` to an explicit ``None`` so the row shape matches.
* **Edge properties are Dgraph facets.** The loader carries
  ``knows.creationDate`` and ``has_member.joinDate`` as facets on the uid
  edge (``load.py::_facet_datetime``). Q-G7 reads the ``creationDate``
  facet as ``friendship_date``; Q-G2 filters memberships by the
  ``joinDate`` facet. Facets are inlined into each child object under a
  key ending ``|<facet>`` (the alias/prefix varies), so ``_facet`` locates
  them by suffix.
* **Q-S2 scans client-side.** Dgraph requires an index for the ``eq``
  function even inside ``@filter``; ``firstName`` is deliberately
  unindexed (the non-indexed scan probe), so Q-S2 enumerates every Person
  and applies the equality in Python -- exactly the full-scan path the
  query is meant to measure.
* **Q-S4 / Q-M2 are unsupported** on Dgraph (non-indexed prefix scan /
  non-indexed sort refused by the engine) and carry no entry.

Two known risks (verified separately by ``compare``):

* **Year-bucket sort coarseness.** ``creationDate @index(year)`` orders
  only to year granularity, so Q-M1 / Q-S5 (and Q-G1's per-friend
  ``orderdesc``) may return an engine-arbitrary within-year top-N rather
  than the reference's exact ordering.
* **Reverse-edge facets.** Q-G2's ``joinDate`` facet is read through the
  reverse ``~has_member`` edge; facet retrieval on a reverse traversal is
  the least-exercised path.

The ``DgraphServerTimer`` cannot reach a callable response's
``latency.processing_ns`` (the response is consumed inside the callable);
it falls back to a ``perf_counter`` proxy, as with OrientDB's gap.
"""

import json
from collections import Counter
from typing import Any, cast

from graphonauts.base.queries import NativeQuery
from graphonauts.base.temporal import iso_to_epoch_ms


def _prefix_upper_bound(prefix: str) -> str:
    """Compute the half-open upper bound for a prefix range scan.

    Dgraph's ``@index(exact)`` token supports ``ge`` (greater-or-
    equal) and ``lt`` (less-than) predicates per its predicate-
    indexing docs but not ``starts_with`` or regex without a
    ``trigram`` index. A prefix search collapses to the half-open
    range ``[prefix, upper)`` where ``upper`` is the prefix with
    its trailing character incremented (e.g., ``"john" -> "joho"``).
    Every string starting with ``prefix`` satisfies ``>= prefix``
    and ``< upper`` simultaneously because string ordering is
    lexicographic at the byte level.
    """
    return prefix[:-1] + chr(ord(prefix[-1]) + 1)


def _facet(obj: dict[str, Any], facet_name: str) -> Any:
    """Read an edge facet inlined into a child object.

    Dgraph inlines a uid-edge facet into each child object under a key
    ending ``|<facet_name>`` -- the prefix is the edge's alias (or the raw
    predicate name, or ``~pred`` on a reverse edge), which varies. Locate
    it by suffix so the caller need not know the prefix. Returns ``None``
    when the edge carried no facet on that child.
    """
    suffix = f"|{facet_name}"
    for key, value in obj.items():
        if key.endswith(suffix):
            return value
    return None


async def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-S1 -- indexed point lookup by LDBC numeric id under the Person type.

    Projects ``id, first_name, last_name, birthday, creation_date`` to match
    the reconciled catalogue projection. ``birthday`` / ``creationDate`` are
    ``datetime`` predicates returned as RFC-3339 strings; the normalizer
    folds them onto epoch-ms like Neo4j's ``toString`` / ``.epochMillis``.
    """
    dql = (
        "{ q(func: eq(ldbc_id, "
        f"{int(person_id)}"
        ")) @filter(type(Person)) { "
        "id: ldbc_id first_name: firstName last_name: lastName "
        "birthday creation_date: creationDate "
        "} }"
    )
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:
    """Q-S2 -- non-indexed scan over ``firstName``, filtered client-side.

    ``firstName`` is intentionally unindexed across every engine in the
    project. Dgraph requires a matching index for the ``eq`` function even
    inside a ``@filter`` (unlike the relational engines, where an unindexed
    ``WHERE`` just scans), so the equality cannot run server-side. The
    query therefore enumerates every Person node via ``func: type(Person)``
    -- the type membership is index-free but enumerable -- and applies the
    equality in Python. This is precisely the full-scan path the canonical
    Q-S2 is designed to measure: every Person row read, then post-filtered
    on ``firstName``.
    """
    dql = "{ q(func: type(Person)) { id: ldbc_id first_name: firstName last_name: lastName } }"
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
    return [row for row in raw if row.get("first_name") == first_name]


async def _q_s3(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-S3 -- indexed range scan over ``Post.creationDate``.

    Repointed from Person to **Post** per the reconciled catalogue. Uses a
    half-open range (``ge(start) AND lt(end)``) to match the reference's
    ``>= start AND < end`` exactly (the earlier inclusive ``between`` would
    over-include a post landing on the upper bound). The ``@index(year)``
    predicate prunes the date space before the per-row comparison. Empty
    ``content`` (image-only posts) is coalesced to ``None`` because the
    loader drops empty strings, so Dgraph omits the key while the reference
    surfaces ``null``.
    """
    start_literal = json.dumps(start_date)
    end_literal = json.dumps(end_date)
    dql = (
        "{ q(func: type(Post)) "
        f"@filter(ge(creationDate, {start_literal}) AND lt(creationDate, {end_literal})) "
        "{ id: ldbc_id creation_date: creationDate content } }"
    )
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
    return [
        {"id": row.get("id"), "creation_date": row.get("creation_date"), "content": row.get("content")}
        for row in raw
    ]


async def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:
    """Q-S5 -- indexed sort plus pagination over ``creationDate``.

    Pagination and ordering ride at the root function as named
    arguments. ``orderdesc: creationDate`` directs Dgraph to read the
    year-bucket index in reverse; ``first`` and ``offset`` operate on the
    resulting stream. Year-bucket coarseness caveat applies (intra-year
    ordering is engine-arbitrary), so the cross-DB comparison may show a
    within-year reordering versus finer-grained indexes.
    """
    dql = (
        "{ q(func: type(Person), orderdesc: creationDate, first: "
        f"{int(limit)}, offset: {int(offset)}"
        ") { id: ldbc_id creation_date: creationDate } }"
    )
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_s6(client: Any, *, email_prefix: str) -> list[dict[str, Any]]:
    """Q-S6 -- indexed prefix scan over ``Person.email``.

    Dgraph's ``email`` predicate carries ``[string] @index(exact)``; the
    ``exact`` tokenizer supports ``ge`` / ``lt`` (but not native prefix
    matching without a ``trigram`` index). The prefix predicate is
    therefore expressed as a half-open range ``ge(email, prefix) AND
    lt(email, upper)``. Dgraph stores the multi-valued ``email`` as an
    unordered set, so a positional "first match" is not reproducible across
    runs; the reference engines all surface the lexicographically smallest
    matching address (their lists arrive effectively sorted), so the callable
    selects the ``min`` of the prefixed candidates per person to reproduce
    that same deterministic representative.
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
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
    return [
        {"id": row["id"], "email": min((e for e in row.get("email", []) if e.startswith(email_prefix)), default="")}
        for row in raw
    ]


async def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M1 -- indexed top-N over ``Person.creationDate``.

    Same root-function pattern as Q-S5 without the ``offset:`` operand:
    ``(orderdesc: creationDate, first: <limit>)`` alongside
    ``func: type(Person)``. The ``@index(year)`` makes ``orderdesc`` legal
    at the root; year-bucket coarseness means intra-year ordering is
    approximate, so the top-N may differ from finer-grained engines within
    the latest year.
    """
    dql = (
        "{ q(func: type(Person), orderdesc: creationDate, first: "
        f"{int(limit)}"
        ") { id: ldbc_id creation_date: creationDate } }"
    )
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_m3(client: Any) -> list[dict[str, Any]]:
    """Q-M3 -- DISTINCT over ``Person.browserUsed`` via ``@groupby``.

    DQL has no ``SELECT DISTINCT`` projection; the idiomatic way to surface
    unique scalar values is ``@groupby``, which partitions the enumerated
    nodes by the predicate and emits one aggregate row per partition.
    ``count(uid)`` is required inside the groupby block (only aggregations
    are allowed there); the response unwrap drops it to keep the row shape
    aligned with the other engines' single-column ``browser_used``.
    """
    dql = "{ q(func: type(Person)) @groupby(browser_used: browserUsed) { count(uid) } }"
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
    if not raw:
        return []
    groups = raw[0].get("@groupby", [])
    return [{"browser_used": group.get("browser_used", "")} for group in groups]


async def _q_a1(client: Any) -> list[dict[str, Any]]:
    """Q-A1 -- COUNT of Person via DQL ``count(uid)``.

    ``func: type(Person)`` enumerates the type membership; the inner
    ``count(uid)`` aggregates that enumeration. ``afetch`` surfaces the
    inner block as ``[{"count": <N>}]``, the canonical Q-A1 row shape.
    """
    dql = "{ q(func: type(Person)) { count(uid) } }"
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_a2(client: Any) -> list[dict[str, Any]]:
    """Q-A2 -- MAX(creationDate) via the value-variable + aggregate pattern.

    DQL expresses a root-level ``MAX`` through a two-block query: the first
    block binds the predicate to a value variable, the second aggregates it
    (``max(val(d))``) in an empty function block. The aliased projection
    gives the canonical ``max_creation_date`` column directly.
    """
    dql = "{ var(func: type(Person)) { d as creationDate } q() { max_creation_date: max(val(d)) } }"
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_a3(client: Any) -> list[dict[str, Any]]:
    """Q-A3 -- group persons by country via inverted traversal.

    Dgraph's ``@groupby`` groups by a predicate of the grouped nodes, not by
    a value derived from a multi-hop traversal, so the count is built by
    inversion: from each country place (``type_label`` is the lower-case
    ``"country"``), reverse-traverse ``~place_is_part_of`` to its cities and
    count the Persons reachable through the reverse ``~person_is_located_in``
    at each city, then ``sum`` those per-city counts up to the country. That
    nested aggregation lives in a silent ``var`` block so the intermediate
    per-city sub-list is never projected; the output ``q`` block re-enumerates
    the countries and reads the rolled-up value variable, yielding one row per
    country with ``country_name`` + ``person_count``.
    """
    dql = (
        '{ var(func: type(Place)) @filter(eq(type_label, "country")) { '
        "~place_is_part_of { city_persons as count(~person_is_located_in) } "
        "country_persons as sum(val(city_persons)) "
        "} "
        'q(func: type(Place)) @filter(eq(type_label, "country")) { '
        "country_name: name person_count: val(country_persons) "
        "} }"
    )
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_a4(client: Any, *, start_date: str, end_date: str, limit: int) -> list[dict[str, Any]]:
    """Q-A4 -- top-N persons by post count in date range via value variable.

    An inner ``var`` block computes each Person's count of authored Posts
    (via reverse ``~post_has_creator``) restricted to the date window and
    the Post type, binding it to ``pc``; the outer block orders by
    ``val(pc)`` desc and slices to top-N. The inclusive ``between`` matches
    the reference's ``>= start AND <= end`` (the end bound is a
    seconds-precision instant). Projects ``person_id`` + ``post_count``.
    """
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
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_a5(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A5 -- top forums by member count.

    ``func: type(Forum)`` enumerates every Forum with an inline
    ``count(has_member)``; the top-N is resolved client-side with the
    reference's ``(member_count DESC, id ASC)`` ordering. Memberless forums
    sort last and never reach the top-N, so this matches the reference's
    inner ``HAS_MEMBER`` join without a server-side filter.
    """
    dql = "{ q(func: type(Forum)) { id: ldbc_id title member_count: count(has_member) } }"
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
    rows = [
        {"id": r.get("id"), "title": r.get("title"), "member_count": r.get("member_count", 0) or 0}
        for r in raw
    ]
    rows.sort(key=lambda r: (-cast(int, r["member_count"]), cast(int, r["id"])))
    return rows[: int(limit)]


async def _q_a6(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-A6 -- most-used tags across posts + comments.

    ``usage_count`` is the sum of a Tag's incoming post and comment
    taggings, counted inline via the reverse ``~post_has_tag`` /
    ``~comment_has_tag`` edges. The two counts are summed and the top-N is
    resolved client-side with ``(usage_count DESC, id ASC)`` -- the
    reference tie-break -- because the sum is a projected expression rather
    than a sortable value variable.
    """
    dql = (
        "{ q(func: type(Tag)) { "
        "id: ldbc_id name "
        "post_count: count(~post_has_tag) "
        "comment_count: count(~comment_has_tag) "
        "} }"
    )
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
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


async def _q_a7(client: Any, *, threshold: int) -> list[dict[str, Any]]:
    """Q-A7 -- persons with more than N friends, HAVING-style.

    A ``var`` block binds each Person's outgoing (directed) KNOWS degree to
    the value variable ``fc as count(knows)``; the outer block keeps those
    above the threshold via ``@filter(gt(val(fc), <threshold>))`` and
    projects the same degree as ``friend_count: val(fc)``. The
    value-variable form is used deliberately instead of ``@filter(gt(count(
    knows), N))`` -- the latter requires a ``@count`` index on ``knows``,
    which the schema does not declare (only ``@reverse``); counting into a
    value variable needs no index. Directed forward ``knows`` matches the
    reference's ``-[:KNOWS]->``. Columns ``id, first_name, last_name,
    friend_count``.
    """
    dql = (
        "{ persons as var(func: type(Person)) { fc as count(knows) } "
        "q(func: uid(persons), orderdesc: val(fc)) @filter(gt(val(fc), "
        f"{int(threshold)}"
        ")) { id: ldbc_id first_name: firstName last_name: lastName friend_count: val(fc) } }"
    )
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_t1(client: Any, *, person_a_id: int, person_b_id: int) -> list[dict[str, Any]]:
    """Q-T1 -- common neighbours via two-block DQL and client-side intersection.

    Dgraph has no INTERSECT operator. Two root-function blocks -- ``a`` for
    person A and ``b`` for person B -- each traverse the directed ``knows``
    predicate. ``@filter(type(Person))`` scopes the traversal to Person
    nodes. The intersection is computed client-side: an id-keyed dict from
    block ``a``'s neighbours kept only where the id also appears in block
    ``b``'s neighbour set.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
    payload = json.loads(res.json)
    a_persons = payload.get("a", []) or []
    b_persons = payload.get("b", []) or []
    a_neighbors: dict[Any, dict[str, Any]] = {p["id"]: p for person in a_persons for p in (person.get("knows") or [])}
    b_ids: set[Any] = {p["id"] for person in b_persons for p in (person.get("knows") or [])}
    return [a_neighbors[nid] for nid in a_neighbors if nid in b_ids]


async def _q_t2(client: Any, *, forum_id: int) -> list[dict[str, Any]]:
    """Q-T2 -- persons who created OR liked a post in a forum.

    Enter at the forum, walk ``container_of`` to its Posts, and off each
    Post collect both the creator (``post_has_creator``) and the likers
    (reverse ``~likes_post``). DQL has no UNION operator, so the union +
    DISTINCT is resolved client-side by keying persons on ``id`` (unique per
    Person, so id-dedup equals the reference's ``(id, first_name,
    last_name)`` DISTINCT). Columns ``id, first_name, last_name``.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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


async def _q_t3(client: Any) -> list[dict[str, Any]]:
    """Q-T3 -- persons with no friends.

    ``@filter(NOT has(knows))`` keeps Persons that carry no outgoing
    ``knows`` edge -- the anti-join / difference the reference expresses as
    ``WHERE NOT (p)-[:KNOWS]->(:Person)``. Columns ``id, first_name,
    last_name``.
    """
    dql = "{ q(func: type(Person)) @filter(NOT has(knows)) { id: ldbc_id first_name: firstName last_name: lastName } }"
    return cast(list[dict[str, Any]], await client.afetch(dql))


async def _q_g1(client: Any, *, person_id: int, limit: int) -> list[dict[str, Any]]:
    """Q-G1 -- friend-of-friend recent messages via nested DQL traversal.

    Walk ``knows`` from the seed to each direct friend, then the reverse
    edges ``~post_has_creator`` / ``~comment_has_creator`` to land on each
    friend's Posts and Comments. The per-predicate facet ``(orderdesc:
    creationDate, first: <limit>)`` caps each friend's contribution; the
    client-side merge sorts by ``(creation_date DESC, content_id DESC)`` and
    slices to the global top-N. Missing ``content`` (image-only posts) is
    kept as ``None`` to match the reference's ``null``.

    Year-bucket coarseness: the per-friend ``orderdesc`` walks the
    ``@index(year)`` in reverse, so a friend with more than ``limit``
    messages in the latest year may contribute an engine-arbitrary subset,
    which can perturb the global top-N versus finer-grained engines.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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


async def _q_g2(client: Any, *, person_id: int, join_date: str) -> list[dict[str, Any]]:
    """Q-G2 -- LDBC IC-5: FoF forums joined after a date + post counts.

    Collect the seed's 1-to-2-hop directed ``knows`` friends (excluding the
    seed) into a uid set, then per friend read (a) their forum memberships
    via reverse ``~has_member`` carrying the ``joinDate`` facet, and (b)
    their authored Posts grouped by containing Forum (reverse
    ``~post_has_creator`` then reverse ``~container_of``). Client-side: for
    each membership whose ``joinDate`` facet is strictly after the param,
    register the forum and add that friend's post count in it (default 0, so
    a qualifying forum with no posts by the friend still appears -- the
    reference's OPTIONAL MATCH). Group by forum, order ``(post_count DESC,
    forum_id ASC)``. Columns ``forum_id, forum_title, post_count``.

    Risk: the ``joinDate`` facet is read through a **reverse** edge
    (``~has_member``) -- the least-exercised facet path.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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

    Dgraph represents a shortest path as a chain nested under the traversed
    predicate: the outer object is the source, each nested object is the next
    hop, and every level carries its internal ``uid`` alongside the terminal
    ``_weight_``. Descend the chain -- following whichever child is itself an
    object, so the traversed predicate need not be hard-coded -- collecting
    uids source-to-target. The target node has no further nested edge.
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


async def _q_g3(client: Any, *, source_id: int, target_id: int) -> list[dict[str, Any]]:
    """Q-G3 -- shortest path between two persons via DQL's ``shortest`` block.

    ``shortest(from, to, depth) { knows }`` walks the directed ``knows``
    predicate from source to target. The ordered path is returned in the
    response's ``_path_`` structure (a nested chain carrying each vertex's
    internal ``uid`` and the total ``_weight_``), not in ``uid(path)`` --
    whose membership proved unreliable, silently dropping vertices. A minimal
    ``result`` block is still required so the ``path`` variable is consumed.
    The ``_path_`` uids are internal, so a second read resolves them to
    ``ldbc_id`` in path order before the endpoints are dropped to leave the
    intermediates. ``depth: 10`` mirrors the reference's ``[:KNOWS*..10]``;
    an unreachable target yields no rows and ``source == target`` collapses to
    ``path_length = 0`` with empty intermediates.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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
        res2 = await txn2.query(map_dql)
    finally:
        await txn2.discard()
    uid_to_ldbc = {
        node["uid"]: int(node["ldbc_id"])
        for node in json.loads(res2.json).get("nodes", [])
        if "uid" in node and "ldbc_id" in node
    }
    id_list = [uid_to_ldbc[u] for u in ordered_uids if u in uid_to_ldbc]
    if len(id_list) != len(ordered_uids):
        return []
    return [{"path_length": len(id_list) - 1, "intermediate_ids": id_list[1:-1]}]


async def _q_g4(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G4 -- friends-of-friends sharing a HAS_INTEREST Tag with the seed.

    Two forward ``knows`` hops land on each friend-of-friend; a sibling
    ``has_interest`` block on the seed captures its Tag set and a nested
    ``has_interest`` block on each friend-of-friend captures theirs. DQL has
    no JOIN/DISTINCT operator, so the shared-tag intersection, the
    ``p3 != seed`` exclusion, and the DISTINCT projection are resolved
    client-side, de-duplicating on ``(p3.id, shared_tag)``. Person names are
    projected BARE (``firstName`` / ``lastName``), matching the loaded data.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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


async def _q_g5(client: Any, *, place_id: int, max_depth: int) -> list[dict[str, Any]]:
    """Q-G5 -- transitive walk UP the Place ``place_is_part_of`` hierarchy.

    A ``var`` block pins the start Place by ``ldbc_id``, then ``func:
    uid(start)) @recurse(...)`` follows ``place_is_part_of`` upward,
    returning a nested chain of ancestor Places. Depth (0 = start Place) is
    computed client-side from the nesting level and rows are sorted
    depth-ascending. ``max_depth + 1`` is inlined as a query literal.
    """
    dql = (
        "{ "
        f"start as var(func: eq(ldbc_id, {int(place_id)})) @filter(type(Place)) {{ }} "
        f"q(func: uid(start)) @recurse(depth: {int(max_depth) + 1}, loop: false) {{ "
        "ldbc_id name type_label place_is_part_of "
        "} "
        "}"
    )
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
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


async def _q_g6(client: Any) -> list[dict[str, Any]]:
    """Q-G6 -- every Forum with its HAS_MEMBER count, zero-member forums kept.

    ``func: type(Forum)`` enumerates every Forum regardless of edges, so the
    LEFT-JOIN / OPTIONAL-MATCH semantics come for free: a memberless Forum
    still yields a row and the inline ``count(has_member)`` reports 0.
    Ordering by ``member_count`` desc is applied client-side because the
    count is projected inline rather than through a sortable value variable.
    """
    dql = "{ q(func: type(Forum)) { id: ldbc_id title member_count: count(has_member) } }"
    raw = cast(list[dict[str, Any]], await client.afetch(dql))
    rows = [{"id": r.get("id"), "title": r.get("title"), "member_count": r.get("member_count", 0) or 0} for r in raw]
    rows.sort(key=lambda r: cast(int, r["member_count"]), reverse=True)
    return rows


async def _q_g7(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-G7 -- direct friends of a person with the friendship date.

    One directed ``knows`` hop from the seed, reading the edge's
    ``creationDate`` facet as ``friendship_date``. The facet is inlined into
    each friend object under a key ending ``|creationDate`` (located by
    ``_facet``); its RFC-3339 string folds onto epoch-ms to match the
    reference's ``k.creationDate.epochMillis``. Columns ``id, first_name,
    last_name, friendship_date``.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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


async def _q_g8(client: Any, *, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Q-G8 -- posts with creator and tags in a one-day window.

    Enter at Posts in the half-open date window (``ge(start) AND lt(end)``,
    matching the reference), then off each Post read its creator
    (``post_has_creator``) and its tags (``post_has_tag``). DQL has no JOIN,
    so the 3-way product is flattened client-side into one row per (post ×
    creator × tag); a Post has exactly one creator, so this equals the
    reference's row set. Missing ``content`` is coalesced to ``None``.
    Columns ``id, content, first_name, last_name, name``.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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


async def _q_g9(client: Any, *, post_id: int) -> list[dict[str, Any]]:
    """Q-G9 -- comments replying to a post, with creators.

    Enter at the Post and walk the reverse ``~reply_of_post`` edge to each
    Comment replying directly to it, reading each comment's creator via
    ``comment_has_creator``. Flattened client-side to one row per (comment ×
    creator) -- one creator per comment -- and sorted by ``creation_date``
    descending to match the reference. Columns ``comment_id, content,
    creation_date, first_name, last_name``.
    """
    if client._client is None:
        await client.aconnect()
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
        res = await txn.query(dql)
    finally:
        await txn.discard()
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
