# Query catalogue

The benchmark runs a single, database-agnostic set of **28 read queries** defined once in [`src/graphonauts/base/queries.py`](../src/graphonauts/base/queries.py) and bound to each engine's native syntax in that engine's adapter `queries.py`. Every entry carries a stable canonical id (`Q-S1`, `Q-G3`, ...), a category, a one-line purpose, and an SF1-locked parameter set. The canonical catalogue is what makes cross-engine comparison well-defined: results are keyed by canonical id, so `graphonauts compare <a> <b>` lines two engines' outputs up row-for-row for the same logical query. This doc owns the query set, the categories, the canonical parameters and their rationale, the per-query semantics, and the cross-engine support/verification matrix.

## Scope

- **This doc** owns *what* is benchmarked: the query set, categories, params, per-query semantics, and the support matrix.
- For *why* a query is unsupported or resolves differently on a given engine, see [inconsistencies](inconsistencies.md); the matrix here links there rather than restating reasons at length.
- For the schema, entity model, and SF1 dataset the queries run over, see [dataset](dataset.md).
- For how each engine's temporal columns are stored and compared (which underpins the date-range and `epochMillis` handling in several queries), see [temporal](temporal.md).
- For how the runner executes a query and times it (native string vs. OGM callable dispatch), see [architecture](architecture.md) and [server-time measurement](measurement/server-time.md).

## The catalogue at a glance

The catalogue is the single source of truth for *what* gets benchmarked ([`base/queries.py:122`](../src/graphonauts/base/queries.py), `QUERY_CATALOG`). Native syntax (SQL, Cypher, AQL, DQL, nGQL, OrientDB extended SQL) lives per-adapter, keyed by the same canonical id, so each engine's idioms can be honoured while comparisons still line up ([`base/queries.py:10`](../src/graphonauts/base/queries.py)).

Five categories, drawn from the `CATEGORIES` tuple ([`base/queries.py:39`](../src/graphonauts/base/queries.py)):

| Category (code) | Ids | Count | Probes |
|---|---|---|---|
| Indexed access (`indexed`) | Q-S1 -- Q-S6 | 6 | point / range / prefix lookups; index-vs-scan tradeoffs |
| Sorting & projection (`sort`) | Q-M1 -- Q-M3 | 3 | top-N sort cost, DISTINCT deduplication |
| Aggregation (`agg`) | Q-A1 -- Q-A7 | 7 | COUNT / MAX / GROUP BY / HAVING; materialised-count paths |
| Set operations (`set`) | Q-T1 -- Q-T3 | 3 | INTERSECT / UNION / anti-join |
| Multi-hop traversal (`traversal`) | Q-G1 -- Q-G9 | 9 | 2--3 hop patterns, shortest path, optional / recursive traversal |
| **Total** | | **28** | |

Many `Q-` ids are an LDBC-derived subset; the rest are graphonauts-only latency probes. Q-G1 (`Q-G1`/IS-2) and Q-G2 (`Q-G2`/IC-5) are direct ports of the official LDBC SNB Interactive short/complex reads; the rest are project-defined ([`base/queries.py:24`](../src/graphonauts/base/queries.py)).

Categories A--E are the read workload this catalogue covers.

## How a query is defined and executed

Each catalogue entry is a frozen `Query` dataclass with `canonical_id`, `category`, `name`, `description`, and `params` ([`base/queries.py:48`](../src/graphonauts/base/queries.py)). Each adapter binds the same id to a `NativeQuery` whose `query` field is **either**:

- a **native query string** in the adapter's dialect, with placeholders following that dialect's convention. The runner sends it through `client.afetch(query, params)` (or sync `client.fetch`); raw drivers use this shape ([`base/queries.py:84`](../src/graphonauts/base/queries.py)).
- a **callable** `(client, **params) -> list[dict] | Awaitable[list[dict]]`. OGM adapters use this shape because their API surface is Python expressions (`Person.nodes.get(id=...)`) rather than query strings; the runner dispatches on `isinstance(query, str)` ([`base/queries.py:73`](../src/graphonauts/base/queries.py), [`base/queries.py:100`](../src/graphonauts/base/queries.py)).

The runner reads canonical `Query.params` and passes them through unchanged; adapter-specific placeholder conventions are the client's concern. For example, Cypher binds `$name` natively, while asyncpg's `_translate_params` helper rewrites `$name` to positional `$1, $2` at call time so the shared catalogue can use one named-parameter style ([`base/queries.py:10`](../src/graphonauts/base/queries.py); [`adapters/postgres/asyncpg/queries.py:1`](../src/graphonauts/adapters/postgres/asyncpg/queries.py)).

## Canonical parameters (SF1-locked)

Parameter values are **SF1-locked**: they are literal in `base/queries.py`, not seeded, so every adapter runs identical inputs and measurements are reproducible and reviewable in a diff. If id `933` (or any locked value) turns out to disagree with a re-loaded SF1 in some way, the catalogue is updated and previously-persisted results become stale by their param hash; the first locked run is the calibration.

`person_id = 933` is reused across Q-S1, Q-T1, Q-G1, Q-G2, Q-G3, Q-G4, Q-G7 as the anchor person, so one person's neighbourhood drives most of the parameterised traversals. The following table lists every catalogue entry's canonical params verbatim from `base/queries.py`.

| Id | Category | Name | Canonical params |
|---|---|---|---|
| Q-S1 | indexed | indexed point lookup | `person_id=933` |
| Q-S2 | indexed | non-indexed point lookup | `first_name="Mahinda"` |
| Q-S3 | indexed | indexed range | `start_date=2010-06-01T00:00:00+00:00`, `end_date=2010-07-01T00:00:00+00:00` |
| Q-S4 | indexed | non-indexed prefix scan | `ip_prefix="1."` |
| Q-S5 | indexed | pagination | `offset=100`, `limit=20` |
| Q-S6 | indexed | indexed prefix search | `email_prefix="John"` |
| Q-M1 | sort | sort with index | `limit=10` |
| Q-M2 | sort | sort without index | `limit=10` |
| Q-M3 | sort | distinct on moderate cardinality | (none) |
| Q-A1 | agg | count entity | (none) |
| Q-A2 | agg | max indexed | (none) |
| Q-A3 | agg | group by country count persons | (none) |
| Q-A4 | agg | top-N persons by post count in date range | `start_date=2010-06-01T00:00:00+00:00`, `end_date=2010-08-31T23:59:59+00:00`, `limit=10` |
| Q-A5 | agg | top forums by member count | `limit=10` |
| Q-A6 | agg | most-used tags across posts and comments | `limit=20` |
| Q-A7 | agg | persons with more than N friends (HAVING) | `threshold=5` |
| Q-T1 | set | common neighbours | `person_a_id=933`, `person_b_id=2199023259063` |
| Q-T2 | set | persons who created or liked a post in a forum (UNION) | `forum_id=137439023186` |
| Q-T3 | set | persons with no friends (NOT EXISTS) | (none) |
| Q-G1 | traversal | friend-of-friend recent posts (IS-2) | `person_id=933`, `limit=10` |
| Q-G2 | traversal | 3-hop traversal with forum filter (IC-5) | `person_id=933`, `join_date=2010-06-01T00:00:00+00:00` |
| Q-G3 | traversal | shortest path between two persons | `source_id=933`, `target_id=6749` |
| Q-G4 | traversal | friends-of-friends sharing a tag interest (IC-10) | `person_id=933` |
| Q-G5 | traversal | recursive place hierarchy | `place_id=111`, `max_depth=10` |
| Q-G6 | traversal | optional forums with member count (outer join) | (none) |
| Q-G7 | traversal | direct friends of a person (1-hop KNOWS) | `person_id=933` |
| Q-G8 | traversal | posts with creator and tags (3-way join) | `start_date=2010-06-01T00:00:00+00:00`, `end_date=2010-06-02T00:00:00+00:00` |
| Q-G9 | traversal | comments replying to a post (REPLY_OF chain) | `post_id=412317942891` |

Values above are exact as of `base/queries.py`. Rationale for a few non-obvious choices, grounded in the catalogue's inline comments:

- **Q-T1 `person_b_id=2199023259063`.** Under **directed** `KNOWS`, persons 933 and 4398 share no common out-neighbour, so the older `(933, 4398)` pair yielded an empty intersection; `(933, 2199023259063)` shares 3, giving a small non-empty result that actually exercises the intersection path ([`base/queries.py:256`](../src/graphonauts/base/queries.py)).
- **Q-G3 `target_id=6749`.** No directed `KNOWS` path `933 -> 4398` exists; `933 -> 6749` is a 4-hop directed shortest path. Neo4j answers it instantly; Postgres's recursive CTE times out (a recorded limitation -- see the matrix and [inconsistencies](inconsistencies.md)) ([`base/queries.py:293`](../src/graphonauts/base/queries.py)).
- **Q-S6 `email_prefix="John"`.** LDBC emails are stored capitalised (`John1234@...`); the prefix must match that case, so the parameter is `"John"`, not `"john"` ([`base/queries.py:166`](../src/graphonauts/base/queries.py)).

> The values above are authoritative -- they are literal in `base/queries.py` and are exactly what the runner executes. Any result cardinalities mentioned below are approximate expectations for orientation, not measured outputs, unless stated otherwise.

## Per-query semantics

Semantics below are grounded in the two reference adapters -- Postgres ([`adapters/postgres/asyncpg/queries.py`](../src/graphonauts/adapters/postgres/asyncpg/queries.py)) and Neo4j ([`adapters/neo4j/neo4j_async/queries.py`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)) -- which are mutually verified equal and serve as the correctness reference for every other engine (see the matrix).

### Category A -- Indexed access (Q-S1 -- Q-S6)

- **Q-S1 -- indexed point lookup.** Single Person read by primary key; the latency floor for every engine. Postgres probes the unique index on `person.id`; Neo4j uses the loader's uniqueness constraint on `Person.id`. Projection is `(id, first_name, last_name, birthday, creation_date)` ([`adapters/postgres/asyncpg/queries.py:134`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:103`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). Returns 1 row.
- **Q-S2 -- non-indexed point lookup.** Persons by `first_name`. `firstName` is deliberately unindexed across every engine, so the planner falls back to a sequential/label scan; paired with Q-S1 to isolate the index-vs-scan delta ([`adapters/postgres/asyncpg/queries.py:16`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:14`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-S3 -- indexed range.** Posts in a one-month window over `Post.creationDate`. Postgres compares via a `::text::timestamptz` double cast so the ISO string parses server-side and the planner reads `idx_person_creation_date`/`idx_post_creation_date` as a B-tree range; Neo4j compares against `datetime($x)` temporals and reads the secondary index on `creationDate` as a range probe ([`adapters/postgres/asyncpg/queries.py:20`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:21`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). See [temporal](temporal.md) for the cross-engine date-storage handling.
- **Q-S4 -- non-indexed prefix scan.** Persons whose `locationIP` starts with `ip_prefix`. The column carries no index; Postgres builds `LIKE $ip_prefix || '%'` server-side, Neo4j uses `STARTS WITH`. Paired with Q-S6 to isolate index-vs-scan on prefix predicates ([`adapters/postgres/asyncpg/queries.py:36`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:127`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-S5 -- pagination.** Skip-N + limit-N over `creationDate`-sorted persons, no filter. Postgres walks `idx_person_creation_date` in reverse and short-circuits after `OFFSET`+`LIMIT`; Neo4j does the same via `SKIP`/`LIMIT` on the sorted-index walk. Offset cost grows linearly ([`adapters/postgres/asyncpg/queries.py:46`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:34`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). Returns exactly 20.
- **Q-S6 -- indexed prefix search.** Persons whose email starts with a prefix; B-tree prefix scan on the indexed property. Postgres queries the `person_email` table with `MIN(email)` per person; Neo4j filters the multi-valued `email` list with `ANY(... STARTS WITH ...)` and projects the first match ([`adapters/postgres/asyncpg/queries.py:158`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:140`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).

### Category B -- Sorting & projection (Q-M1 -- Q-M3)

- **Q-M1 -- sort with index.** Top-N persons ordered by indexed `creationDate` descending, `LIMIT`. Structural twin of Q-S5 with the skip removed; isolates the pure top-N indexed-walk cost ([`adapters/postgres/asyncpg/queries.py:166`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:149`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). Returns exactly 10.
- **Q-M2 -- sort without index.** Same shape over unindexed `firstName`; the planner must full-scan and sort. The Q-M2/Q-M1 latency ratio isolates the engine's sort-cost contribution ([`adapters/postgres/asyncpg/queries.py:71`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:55`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). This is the one query where several engines resolve the `LIMIT`-boundary tie non-deterministically (see the matrix and [inconsistencies](inconsistencies.md)).
- **Q-M3 -- distinct on moderate cardinality.** `DISTINCT browser_used` / `browserUsed` across persons; a single-column result (browser cardinality is small). Tests the engine's deduplication strategy ([`adapters/postgres/asyncpg/queries.py:174`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:160`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).

### Category C -- Aggregation (Q-A1 -- Q-A7)

- **Q-A1 -- count entity.** `COUNT(*)` / `COUNT(p)` of Person; materialised-count vs. scan ([`adapters/postgres/asyncpg/queries.py:178`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:164`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-A2 -- max indexed.** `MAX(creationDate)`; engines with index-only scans answer instantly ([`adapters/postgres/asyncpg/queries.py:182`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:168`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-A3 -- persons per country.** Person -> located-in city -> part-of country traversal, grouped and counted. Postgres joins `place` to itself via `partof_id`; Neo4j walks `[:IS_LOCATED_IN]->(:Place)-[:IS_PART_OF]->(country:Place)` ([`adapters/postgres/asyncpg/queries.py:186`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:172`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-A4 -- top-N persons by post count in date range.** Windowed aggregation: filter posts by date, group by creator, order by count, top-N ([`adapters/postgres/asyncpg/queries.py:196`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:179`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-A5 -- top forums by member count.** Junction-table aggregation over forum membership, top-N by member count with `(member_count DESC, id ASC)` tie-break ([`adapters/postgres/asyncpg/queries.py:324`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:263`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-A6 -- most-used tags across posts and comments.** Tag usage counted across both post-tagging and comment-tagging (a `UNION ALL` of the two junctions in SQL; a `m:Post OR m:Comment` label disjunction in Cypher), top-N ([`adapters/postgres/asyncpg/queries.py:335`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:272`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-A7 -- persons with more than N friends (HAVING).** Group persons by outgoing `KNOWS` degree and keep those above `threshold` ([`adapters/postgres/asyncpg/queries.py:347`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:282`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).

### Category D -- Set operations (Q-T1 -- Q-T3)

- **Q-T1 -- common neighbours (INTERSECT).** Persons known by both A and B. Postgres uses `INTERSECT` of two `knows` joins; Neo4j collects both neighbour sets and applies `apoc.coll.intersection` ([`adapters/postgres/asyncpg/queries.py:210`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:190`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-T2 -- created or liked a post in a forum (UNION).** Union of post creators and post likers within one forum ([`adapters/postgres/asyncpg/queries.py:358`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:292`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-T3 -- persons with no friends (NOT EXISTS).** Persons with no outgoing `KNOWS` edge; an anti-join / difference. Postgres uses `NOT EXISTS`; Neo4j uses `WHERE NOT (p)-[:KNOWS]->(:Person)` ([`adapters/postgres/asyncpg/queries.py:371`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:302`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).

### Category E -- Multi-hop traversal (Q-G1 -- Q-G9)

- **Q-G1 -- friend-of-friend recent posts (IS-2).** Two-hop: from a Person, follow `KNOWS` to direct friends, then to the posts/comments each friend authored, ordered by recency, top-N. Postgres unifies the post and comment branches with `UNION ALL` (their id ranges are disjoint, so dedup is redundant); Neo4j walks `<-[:HAS_CREATOR]-(m)`, where the single `:HAS_CREATOR` type catches both `:Post` and `:Comment`. Sort key `(creationDate DESC, id DESC)` is the shared tie-break so cross-engine top-10 tuples match ([`adapters/postgres/asyncpg/queries.py:225`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:203`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). Returns exactly 10. Direct port of LDBC IS-2.
- **Q-G2 -- 3-hop traversal with forum filter (IC-5).** Friends-of-friends (1--2 hops), the forums they joined after `join_date`, and each friend's post counts in those forums (an outer join so zero-post forums appear). Postgres builds the friend set with a `UNION`ed CTE and `LEFT JOIN`s posts; Neo4j uses `KNOWS*1..2` + `OPTIONAL MATCH` on `CONTAINER_OF`/`HAS_CREATOR` ([`adapters/postgres/asyncpg/queries.py:243`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:212`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). Direct port of LDBC IC-5.
- **Q-G3 -- shortest path between two persons.** Variable-depth shortest path on the (directed) `KNOWS` subgraph, capped at 10 hops. Neo4j uses native `shortestPath((a)-[:KNOWS*..10]->(b))`; Postgres uses a `WITH RECURSIVE` BFS CTE with a path-array cycle guard ([`adapters/postgres/asyncpg/queries.py:264`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:225`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)). The Postgres recursive CTE times out (>120s) -- a recorded relational-vs-graph limitation; see the matrix and [inconsistencies](inconsistencies.md).
- **Q-G4 -- friends-of-friends sharing a tag interest (IC-10).** FoF who share one of the source person's tag interests; a converging two-path pattern with `DISTINCT` ([`adapters/postgres/asyncpg/queries.py:286`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:235`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-G5 -- recursive place hierarchy.** Transitive ancestor walk up the Place hierarchy (city -> country -> continent) via variable-length traversal / recursive CTE, capped by `max_depth` ([`adapters/postgres/asyncpg/queries.py:300`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:245`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-G6 -- optional forums with member count (outer join).** Every forum with its member count including empty forums; `OPTIONAL MATCH` / `LEFT JOIN` outer-join semantics ([`adapters/postgres/asyncpg/queries.py:313`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:253`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-G7 -- direct friends (1-hop KNOWS).** Directed one-hop `KNOWS` walk returning the friendship edge date ([`adapters/postgres/asyncpg/queries.py:379`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:310`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-G8 -- posts with creator and tags (3-way join).** Posts in a one-day window joined to their creator and tags ([`adapters/postgres/asyncpg/queries.py:389`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:318`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).
- **Q-G9 -- comments replying to a post (REPLY_OF chain).** Comments directly replying to one post, with their creators, ordered by recency ([`adapters/postgres/asyncpg/queries.py:401`](../src/graphonauts/adapters/postgres/asyncpg/queries.py); [`adapters/neo4j/neo4j_async/queries.py:328`](../src/graphonauts/adapters/neo4j/neo4j_async/queries.py)).

## Cross-engine support & verification matrix

Rows are the 8 target engines; columns are the 28 canonical ids. Glyphs:

- **✅** -- bound in the adapter's `queries.py` **and** verified equal to the Postgres/Neo4j reference via `graphonauts compare`.
- **≈** -- bound and equal up to an engine-arbitrary tie-break at a `LIMIT` boundary (a recorded finding, not a defect).
- **➖** -- not supported / not bound on this engine (see [inconsistencies](inconsistencies.md) for the reason).

**Postgres and Neo4j are the reference pair**, mutually verified equal; every other engine is checked against this reference with `graphonauts compare`. The verdicts below are cross-checked against each engine's `queries.py` (the ➖ cells are ids not bound in that adapter).

| Engine | S1 | S2 | S3 | S4 | S5 | S6 | M1 | M2 | M3 | A1 | A2 | A3 | A4 | A5 | A6 | A7 | T1 | T2 | T3 | G1 | G2 | G3 | G4 | G5 | G6 | G7 | G8 | G9 |
|---|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|----|
| **postgres** (ref) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ➖ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| **neo4j** (ref) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| memgraph | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ≈ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| arangodb | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ≈ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| dgraph | ✅ | ✅ | ✅ | ➖ | ✅ | ✅ | ✅ | ➖ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| orientdb | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ≈ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| nebulagraph | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ≈ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| gremlin | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ | ➖ |

Notes on non-✅ cells (see [inconsistencies](inconsistencies.md) for the full reasons):

- **postgres · Q-G3 (➖ here).** The recursive shortest-path CTE times out (>120s); recorded as a relational-vs-graph limitation, so it is not compared. It is shown as ➖ here because no comparable result is produced (an engine limitation -- too expensive -- rather than a semantic gap). Neo4j answers it.
- **Q-M2 (≈ on memgraph, arangodb, orientdb, nebulagraph).** `ORDER BY firstName LIMIT 10` cuts through a large block of persons tied on `firstName` (`"A."`); each engine returns a different valid top-10. Recorded as a tie-break nondeterminism finding, not a defect (the query is a non-indexed-sort performance probe). OrientDB does execute it, resolving the ties differently.
- **dgraph · Q-S4 and Q-M2 (➖).** These two ids are **not bound** in Dgraph's `queries.py` -- confirmed by inspecting `adapters/dgraph/pydgraph_async/queries.py` and `pydgraph_sync/queries.py`, whose `QUERIES` dicts contain 26 ids and omit `Q-S4`/`Q-M2`. Q-S4 (non-indexed prefix scan) needs a trigram index Dgraph does not carry; Q-M2 (non-indexed sort) is refused because Dgraph will not `ORDER BY` an unindexed predicate. The other 26 ids verify equal to the reference (checked with `graphonauts compare`; see [inconsistencies](inconsistencies.md)). Dgraph has no OGM.
- **nebulagraph · Q-S2 and Q-S4 (✅).** NebulaGraph's distributed engine has no bare-tag scan path, but both queries are bound and run via a sentinel-enumeration fallback that filters `firstName`/`locationIP STARTS WITH` in graphd, and both verify equal to the reference (checked with `graphonauts compare`; Q-S4 returns 905 rows). NebulaGraph has no OGM.
- **gremlin (➖ across the row).** The Gremlin adapter is **load-only**: its loader (`adapters/gremlin/load.py`) and client (`gremlin_python_wrapped_async/client.py`) are both implemented, but the adapter carries **no `queries.py`**, so no canonical id is bound and the benchmark/query surface is intentionally out of scope. Confirmed by directory inspection.

### Per-engine client coverage

Where an engine has multiple client surfaces (raw driver(s) and/or an OGM), the verdicts above hold across all of that engine's reconciled clients; sibling clients ship identical query text and give identical verdicts. The four OGM clients (`neo4j/neomodel`, `memgraph/gqlalchemy`, `arangodb/python_arango_async_pydantic`, `orientdb/aioorient_ogm`) bind the full 28-query catalogue as callables: every same-engine compare against the native sibling is 28/28 and every official `compare <db> neo4j` is 27/28, the sole non-match being Q-M2's shared tie-break. Confirmed by inspection: each of these adapters' `queries.py` resolves all 28 canonical ids.

## Approximate SF1 result cardinalities

These are documented expectations, provided for orientation only; actual outputs are what `capture`/`compare` records against the loaded SF1 dataset. (The SF1 Person count is **9,892** -- see [dataset](dataset.md).)

| Id | Documented expectation |
|---|---|
| Q-S1 | 1 row |
| Q-S5 | exactly 20 |
| Q-M1 / Q-M2 | exactly 10 each |
| Q-M3 | < 10 distinct browsers |
| Q-A1 | 1 row (count = 9,892) |
| Q-A2 | 1 row |
| Q-A4 | exactly 10 |
| Q-G1 | exactly 10 |

For the authoritative per-query definitions and parameters, see [`base/queries.py`](../src/graphonauts/base/queries.py).
