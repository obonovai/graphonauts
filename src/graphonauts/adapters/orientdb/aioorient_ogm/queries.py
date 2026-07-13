"""aioorient OGM native bindings for the canonical catalog.

This adapter maximises genuine OGM-layer coverage where aioorient's Query DSL
can express the query, and falls back to the OGM client's raw ``afetch``
surface for the shapes the DSL cannot reach reliably.

* **Graph DSL path** -- the single-label ``Person`` projections, scans, sorts,
  and the ``count`` / ``max`` / ``distinct`` aggregates (Q-S1, Q-S2, Q-S4,
  Q-S5, Q-M1, Q-M2, Q-M3, Q-A1, Q-A2). ``graph.query(Person).where(...)`` and
  the ``What.*`` projection helpers build the SQL and hydrate rows through the
  typed property descriptors -- the hydration is the OGM tax this adapter
  measures. ``creationDate`` (native ``DateTime``) and ``birthday`` (native
  ``Date``) hydrate to Python ``datetime`` / ``date`` via their descriptors,
  which the normaliser folds onto epoch-milliseconds.
* **Raw-``afetch`` path** -- everything else (Q-S3, Q-S6, Q-A3..Q-A7, the set
  ops, and every multi-hop / traversal / ``MATCH`` / ``shortestPath`` query).
  These reuse the **verified ``aioorient`` sibling's OrientDB SQL** definitions
  verbatim -- the OGM client inherits ``afetch`` from that raw client, so
  reusing the sibling's ``QUERIES`` entries runs the same reference-equal SQL
  (including the date-``date(...)`` splicing, empty-``content`` coalesce,
  directed ``KNOWS``, and the multi-step Q-G2 / Q-G3 client-side folding). No
  catalogue query is inexpressible, so nothing is marked "not possible".

Two reconciled queries deliberately leave the DSL for the raw path: Q-S3 (the
``Post.creationDate`` range needs native ``date(...)`` literals) and Q-S6 (a
bare ``email LIKE`` matches an ``EMBEDDEDLIST``'s string form, not its
elements, so the sibling anchors on ``email[0]``).
"""

from typing import Any

from aioorient.ogm.what import What

from graphonauts.adapters.orientdb.aioorient import queries as _raw
from graphonauts.adapters.orientdb.aioorient_ogm.models import Person
from graphonauts.base.queries import NativeQuery


async def _q_s1(client: Any, *, person_id: int) -> list[dict[str, Any]]:
    """Q-S1 -- indexed point lookup via the Graph DSL; hydrates the 5-column projection."""
    if client.graph is None:
        await client.aconnect()
    person = await client.graph.query(Person).where(Person.id == person_id).first()
    if person is None:
        return []
    return [
        {
            "id": person.id,
            "first_name": person.firstName,
            "last_name": person.lastName,
            "birthday": person.birthday,
            "creation_date": person.creationDate,
        }
    ]


async def _q_s2(client: Any, *, first_name: str) -> list[dict[str, Any]]:
    """Q-S2 -- non-indexed firstName scan via the Graph DSL; per-row hydration is the OGM tax."""
    if client.graph is None:
        await client.aconnect()
    persons = await client.graph.query(Person).where(Person.firstName == first_name).all()
    return [{"id": p.id, "first_name": p.firstName, "last_name": p.lastName} for p in persons]


async def _q_s4(client: Any, *, ip_prefix: str) -> list[dict[str, Any]]:
    """Q-S4 -- non-indexed locationIP prefix scan via the DSL ``startswith`` operator."""
    if client.graph is None:
        await client.aconnect()
    persons = await client.graph.query(Person).where(Person.locationIP.startswith(ip_prefix)).all()
    return [{"id": p.id, "location_ip": p.locationIP} for p in persons]


async def _q_s5(client: Any, *, offset: int, limit: int) -> list[dict[str, Any]]:
    """Q-S5 -- indexed creationDate sort + pagination via the DSL order_by/skip/limit."""
    if client.graph is None:
        await client.aconnect()
    persons = (
        await client.graph.query(Person).order_by(Person.creationDate, descending=True).skip(offset).limit(limit).all()
    )
    return [{"id": p.id, "creation_date": p.creationDate} for p in persons]


async def _q_m1(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M1 -- indexed top-N over creationDate via the DSL order_by/limit."""
    if client.graph is None:
        await client.aconnect()
    persons = await client.graph.query(Person).order_by(Person.creationDate, descending=True).limit(limit).all()
    return [{"id": p.id, "creation_date": p.creationDate} for p in persons]


async def _q_m2(client: Any, *, limit: int) -> list[dict[str, Any]]:
    """Q-M2 -- non-indexed top-N over firstName via the DSL order_by/limit."""
    if client.graph is None:
        await client.aconnect()
    persons = await client.graph.query(Person).order_by(Person.firstName).limit(limit).all()
    return [{"id": p.id, "first_name": p.firstName} for p in persons]


async def _q_m3(client: Any) -> list[dict[str, Any]]:
    """Q-M3 -- DISTINCT browserUsed via the DSL ``What.distinct`` aggregate projection."""
    if client.graph is None:
        await client.aconnect()
    rows = await client.graph.query(Person).projections(What.distinct(Person.browserUsed).as_("browser_used")).all()
    return [{"browser_used": dict(row.fields).get("browser_used", "")} for row in rows]


async def _q_a1(client: Any) -> list[dict[str, Any]]:
    """Q-A1 -- COUNT entity via the DSL ``What.count`` aggregate projection."""
    if client.graph is None:
        await client.aconnect()
    count = await client.graph.query(Person).projections(What.count().as_("count")).scalar()
    return [{"count": int(count) if count is not None else 0}]


async def _q_a2(client: Any) -> list[dict[str, Any]]:
    """Q-A2 -- MAX(creationDate) via the DSL ``What.max`` aggregate projection."""
    if client.graph is None:
        await client.aconnect()
    max_creation_date = (
        await client.graph.query(Person).projections(What.max(Person.creationDate).as_("max_creation_date")).scalar()
    )
    return [{"max_creation_date": max_creation_date}]


# DSL-expressed queries (genuine OGM-layer coverage).
QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(canonical_id="Q-S1", query=_q_s1),
    "Q-S2": NativeQuery(canonical_id="Q-S2", query=_q_s2),
    "Q-S4": NativeQuery(canonical_id="Q-S4", query=_q_s4),
    "Q-S5": NativeQuery(canonical_id="Q-S5", query=_q_s5),
    "Q-M1": NativeQuery(canonical_id="Q-M1", query=_q_m1),
    "Q-M2": NativeQuery(canonical_id="Q-M2", query=_q_m2),
    "Q-M3": NativeQuery(canonical_id="Q-M3", query=_q_m3),
    "Q-A1": NativeQuery(canonical_id="Q-A1", query=_q_a1),
    "Q-A2": NativeQuery(canonical_id="Q-A2", query=_q_a2),
}

# Raw-``afetch`` queries: reuse the verified ``aioorient`` sibling's OrientDB SQL
# definitions verbatim (the OGM client inherits ``afetch`` from that raw client).
# These are the shapes the Query DSL cannot reliably express: temporal-range
# filters (Q-S3), the embedded-list email anchor (Q-S6), traversal aggregates,
# set operations, ``MATCH`` patterns, ``shortestPath``, and multi-step folding.
_RAW_REUSED_IDS = (
    "Q-S3",
    "Q-S6",
    "Q-A3",
    "Q-A4",
    "Q-A5",
    "Q-A6",
    "Q-A7",
    "Q-T1",
    "Q-T2",
    "Q-T3",
    "Q-G1",
    "Q-G2",
    "Q-G3",
    "Q-G4",
    "Q-G5",
    "Q-G6",
    "Q-G7",
    "Q-G8",
    "Q-G9",
)
for _qid in _RAW_REUSED_IDS:
    QUERIES[_qid] = _raw.QUERIES[_qid]
