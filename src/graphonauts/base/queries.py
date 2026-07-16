"""Canonical benchmark-query catalog (database-agnostic).

This module is the single source of truth for *what* gets benchmarked. Every
entry names a canonical id (``"Q-S1"``), the category it belongs to, a short
human-readable description, and the SF1 parameter values the query runs with.
The actual native syntax (SQL for Postgres, Cypher for Neo4j, AQL for ArangoDB,
and so on) lives in each adapter's ``queries.py`` keyed by the same canonical
id.

The split is deliberate: the catalog is shared across adapters so cross-DB
comparisons line up by canonical id, while native syntax stays per-adapter so
each engine's idioms can be honoured. The benchmark runner reads the canonical
``Query.params`` and passes them through to ``client.afetch(native.query,
params)`` without re-binding -- adapter-specific placeholder conventions are
the client's concern (asyncpg's positional ``$1, $2`` rewrite, Cypher's
``$name`` natively, etc.).

The catalog covers read queries of various shapes including indexed access,
sorting, aggregation, set operations, and multi-hop traversal.

Parameter values are SF1-locked. The LDBC SNB Interactive workload mapping holds
for Q-G1/IS-2 and Q-G2/IC-5 (direct ports of the official short / complex read
queries); the rest are project-defined.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Final, Literal

# Mypy refuses ``Literal[str_var]``, so categories live as a tuple of literals.
QueryCategory = Literal["indexed", "sort", "agg", "set", "traversal"]

CATEGORIES: Final[tuple[QueryCategory, ...]] = (
    "indexed",
    "sort",
    "agg",
    "set",
    "traversal",
)


@dataclass(frozen=True, kw_only=True)
class Query:
    """One catalog entry. Database-agnostic.

    Attributes:
        canonical_id: Stable cross-DB identifier (``"Q-S1"``, ``"Q-G3"`` ...).
            Used as the lookup key into each adapter's native QUERIES dict and
            as the persistence path component for ``BenchmarkResult``.
        category: One of ``CATEGORIES``. Drives category-level reporting in
            ``summarize`` and is the ``--category`` filter handle on the CLI.
        name: Short human-readable label (``"indexed point lookup"``). Shown in
            CLI summary tables alongside the canonical id.
        description: One-sentence purpose.
        params: SF1-locked parameter values. The adapter-side query string
            references these by name (``$person_id`` etc.).
    """

    canonical_id: str
    category: QueryCategory
    name: str
    description: str
    params: dict[str, Any] = field(default_factory=dict)


QueryCallable = Callable[..., Awaitable[list[dict[str, Any]]] | list[dict[str, Any]]]
"""Callable shape a native query may take in lieu of a query string.

The callable receives the connected client as its first positional argument
and the canonical ``Query.params`` as keyword arguments, and returns an
awaitable list of records. The Dgraph and NebulaGraph adapters bind every query
this way (and OrientDB binds several) -- their wire protocols need client-side
logic such as variable inlining, VID prefixing, or split-pipeline joins that a
static query string cannot express -- while the other adapters bind plain query
strings.
"""


@dataclass(frozen=True)
class NativeQuery:
    """One adapter's native-syntax binding of a canonical Query.

    The ``query`` attribute holds one of two shapes:

    * A native query string in the adapter's syntax -- SQL (Postgres), Cypher
      (Neo4j / Memgraph), AQL (ArangoDB), DQL (Dgraph), OrientDB extended SQL,
      or nGQL (NebulaGraph). Parameter placeholders follow the adapter's
      convention; the canonical ``Query.params`` dictionary binds to the names
      used in the string. Raw drivers use this shape.
    * A callable taking ``(client, **params)`` and returning either
      ``list[dict[str, Any]]`` (sync clients) or
      ``Awaitable[list[dict[str, Any]]]`` (async clients). OGM adapters use
      this shape because their API surface consists of Python expressions
      (``Person.nodes.get(id=...)``) rather than query strings.

    The runner dispatches on ``isinstance(query, str)``: string queries go
    through ``client.afetch(query, params)`` (or sync ``client.fetch``);
    callable queries go through ``query(client, **params)``. Server-time
    timers in ``adapters/<db>/server_timer.py`` handle both shapes.

    Attributes:
        canonical_id: Matches the canonical ``Query.canonical_id`` this binds.
        query: Native query string OR a ``QueryCallable`` that executes the
            query against a connected client and returns hydrated records.
    """

    canonical_id: str
    query: str | QueryCallable


# ---------------------------------------------------------------------------
# Catalog
# ---------------------------------------------------------------------------

QUERY_CATALOG: Final[list[Query]] = [
    # --- Category A: Indexed access ---
    Query(
        canonical_id="Q-S1",
        category="indexed",
        name="indexed point lookup",
        description="Single-person read by primary key. Latency floor for every engine.",
        params={"person_id": 933},
    ),
    Query(
        canonical_id="Q-S2",
        category="indexed",
        name="non-indexed point lookup",
        description="Persons by first name. Forces a full table scan; paired with Q-S1.",
        params={"first_name": "Mahinda"},
    ),
    Query(
        canonical_id="Q-S3",
        category="indexed",
        name="indexed range",
        description="Posts created in a one-month window using the Post.creationDate index.",
        params={
            "start_date": "2010-06-01T00:00:00+00:00",
            "end_date": "2010-07-01T00:00:00+00:00",
        },
    ),
    Query(
        canonical_id="Q-S4",
        category="indexed",
        name="non-indexed prefix scan",
        description="Persons whose locationIP starts with a prefix. Forces a scan.",
        params={"ip_prefix": "1."},
    ),
    Query(
        canonical_id="Q-S5",
        category="indexed",
        name="pagination",
        description="Skip-N + limit-N over creationDate-sorted persons.",
        params={"offset": 100, "limit": 20},
    ),
    Query(
        canonical_id="Q-S6",
        category="indexed",
        name="indexed prefix search",
        description="Persons whose email starts with a prefix; B-tree prefix scan on indexed property.",
        # LDBC emails are stored capitalised (``John1234@...``); the prefix must match that case.
        params={"email_prefix": "John"},
    ),
    # --- Category B: Sorting & projection ---
    Query(
        canonical_id="Q-M1",
        category="sort",
        name="sort with index",
        description="Top-N persons ordered by indexed creationDate; engine reads the index in order.",
        params={"limit": 10},
    ),
    Query(
        canonical_id="Q-M2",
        category="sort",
        name="sort without index",
        description="Top-N persons ordered by non-indexed firstName; forces a full sort.",
        params={"limit": 10},
    ),
    Query(
        canonical_id="Q-M3",
        category="sort",
        name="distinct on moderate cardinality",
        description="DISTINCT browserUsed across persons; tests deduplication strategy.",
        params={},
    ),
    # --- Category C: Aggregation ---
    Query(
        canonical_id="Q-A1",
        category="agg",
        name="count entity",
        description="COUNT(*) of Person. Tests materialised-count vs scan.",
        params={},
    ),
    Query(
        canonical_id="Q-A2",
        category="agg",
        name="max indexed",
        description="MAX(creationDate). Engines with index-only scans answer instantly.",
        params={},
    ),
    Query(
        canonical_id="Q-A3",
        category="agg",
        name="group by country count persons",
        description="Persons per country via place -> partOf -> country traversal.",
        params={},
    ),
    Query(
        canonical_id="Q-A4",
        category="agg",
        name="top-N persons by post count in date range",
        description="Windowed aggregation: filter posts, group by creator, top-N.",
        params={
            "start_date": "2010-06-01T00:00:00+00:00",
            "end_date": "2010-08-31T23:59:59+00:00",
            "limit": 10,
        },
    ),
    Query(
        canonical_id="Q-A5",
        category="agg",
        name="top forums by member count",
        description="Junction-table aggregation over forum membership; top-N by member count.",
        params={"limit": 10},
    ),
    Query(
        canonical_id="Q-A6",
        category="agg",
        name="most-used tags across posts and comments",
        description="Tag usage counted across both post and comment tagging; top-N.",
        params={"limit": 20},
    ),
    Query(
        canonical_id="Q-A7",
        category="agg",
        name="persons with more than N friends (HAVING)",
        description="Group persons by outgoing KNOWS degree, keep those above a threshold.",
        params={"threshold": 5},
    ),
    # --- Category D: Set operations ---
    Query(
        canonical_id="Q-T1",
        category="set",
        name="common neighbours",
        description="Persons known by both A and B; tests intersection.",
        # 933 & 4398 share no common out-neighbour under directed KNOWS; 933 & 2199023259063 share 3.
        params={"person_a_id": 933, "person_b_id": 2199023259063},
    ),
    Query(
        canonical_id="Q-T2",
        category="set",
        name="persons who created or liked a post in a forum (UNION)",
        description="Union of post creators and post likers within one forum.",
        params={"forum_id": 137439023186},
    ),
    Query(
        canonical_id="Q-T3",
        category="set",
        name="persons with no friends (NOT EXISTS)",
        description="Persons with no outgoing KNOWS edge; tests anti-join / difference.",
        params={},
    ),
    # --- Category E: Multi-hop traversal ---
    Query(
        canonical_id="Q-G1",
        category="traversal",
        name="friend-of-friend recent posts (IS-2)",
        description="LDBC IS-2: recent posts/comments from a person's direct friends.",
        params={"person_id": 933, "limit": 10},
    ),
    Query(
        canonical_id="Q-G2",
        category="traversal",
        name="3-hop traversal with forum filter (IC-5)",
        description="LDBC IC-5: forums that friends-of-friends joined after a date, post counts.",
        params={"person_id": 933, "join_date": "2010-06-01T00:00:00+00:00"},
    ),
    Query(
        canonical_id="Q-G3",
        category="traversal",
        name="shortest path between two persons",
        description="Variable-depth shortest path on the KNOWS subgraph.",
        # No directed KNOWS path 933->4398 exists; 933->6749 is a 4-hop directed shortest path.
        # Neo4j answers instantly; Postgres's recursive CTE times out (recorded limitation).
        params={"source_id": 933, "target_id": 6749},
    ),
    Query(
        canonical_id="Q-G4",
        category="traversal",
        name="friends-of-friends sharing a tag interest (IC-10)",
        description=(
            "Friends-of-friends who share one of the source person's tag interests; "
            "tests a converging two-path pattern with DISTINCT."
        ),
        params={"person_id": 933},
    ),
    Query(
        canonical_id="Q-G5",
        category="traversal",
        name="recursive place hierarchy",
        description=(
            "Transitive ancestor walk up the Place hierarchy (city -> country -> continent) "
            "via variable-length traversal; tests recursive / CTE-style paths."
        ),
        params={"place_id": 111, "max_depth": 10},
    ),
    Query(
        canonical_id="Q-G6",
        category="traversal",
        name="optional forums with member count (outer join)",
        description=(
            "Every forum with its member count including empty forums; tests OPTIONAL MATCH / "
            "LEFT-JOIN outer-join semantics."
        ),
        params={},
    ),
    Query(
        canonical_id="Q-G7",
        category="traversal",
        name="direct friends of a person (1-hop KNOWS)",
        description="Directed one-hop KNOWS walk with the friendship edge date.",
        params={"person_id": 933},
    ),
    Query(
        canonical_id="Q-G8",
        category="traversal",
        name="posts with creator and tags (3-way join)",
        description="Posts in a one-day window joined to their creator and tags.",
        params={
            "start_date": "2010-06-01T00:00:00+00:00",
            "end_date": "2010-06-02T00:00:00+00:00",
        },
    ),
    Query(
        canonical_id="Q-G9",
        category="traversal",
        name="comments replying to a post (REPLY_OF chain)",
        description="Comments directly replying to one post, with their creators.",
        params={"post_id": 412317942891},
    ),
]


_CATALOG_BY_ID: Final[dict[str, Query]] = {q.canonical_id: q for q in QUERY_CATALOG}


def get_query(canonical_id: str) -> Query:
    """Look up a Query by canonical id.

    Raises:
        KeyError: ``canonical_id`` is not in the catalog. The caller is
            expected to validate via ``canonical_id in {q.canonical_id for q in
            QUERY_CATALOG}`` before invoking; the harness CLI validates earlier.
    """
    return _CATALOG_BY_ID[canonical_id]


def get_all_canonical_ids() -> list[str]:
    """Return every canonical id in catalog order."""
    return [q.canonical_id for q in QUERY_CATALOG]
