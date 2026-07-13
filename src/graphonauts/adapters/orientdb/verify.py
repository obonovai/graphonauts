"""OrientDB verify queries -- per-class vertex and edge counts.

With one OrientDB edge class per LDBC canonical name, every count is a
plain ``SELECT count(*) AS count FROM <class>`` -- the server resolves it
from cluster metadata without scanning records or dereferencing endpoint
vertices. The earlier shared-class design (``LIKES``, ``IS_LOCATED_IN``,
``HAS_TAG``, ``HAS_CREATOR``, ``REPLY_OF``) needed ``WHERE out.@class = ...
AND in.@class = ...`` filters to discriminate canonical names sharing one
class; those filters forced a per-edge dereference of both endpoint
vertices and dominated verify wall time on the multi-million-edge classes.

The query set is generated from
:mod:`graphonauts.adapters.orientdb._shared.schema` so that adding or
renaming an entity flows through to verify automatically. Every query
aliases its scalar to ``count`` because the harness in
:mod:`graphonauts.commands.verify` reads ``records[0]["count"]`` --
without the alias the ``afetch`` row would surface a vendor-specific
column name like ``count(*)`` and the lookup would miss.

Multi-valued ``Person`` properties (``email``, ``language``) are reported
via ``sum(<field>.size())`` -- this matches Postgres's junction-row count
from the MergeForeign variant, providing a cross-DB sanity check that
the semicolon-split-and-list-store path landed every value.
"""

from graphonauts.adapters.orientdb._shared.schema import (
    EDGE_DEFINITIONS,
    RESERVED_CLASSES,
    VERTEX_CLASSES,
)
from graphonauts.base.verify import VerifyQuery


def _q(name: str) -> str:
    """Back-quote class names colliding with OrientDB SQL reserved words."""
    return f"`{name}`" if name in RESERVED_CLASSES else name


def _vertex_count(label: str) -> str:
    return f"SELECT count(*) AS count FROM {_q(label)}"


def _person_multivalued_count(field: str) -> str:
    """Sum the EMBEDDEDLIST size across all Persons.

    OrientDB's ``.size()`` collection method returns the element count;
    ``sum()`` over the per-row sizes gives the total flat-row equivalent
    that the Postgres MergeForeign junction-table count produces.
    """
    return f"SELECT sum({field}.size()) AS count FROM Person"


def _edge_count(canonical: str) -> str:
    """Return the count query for one LDBC canonical edge key.

    Under the flat-schema design the canonical name itself is the
    OrientDB edge class, so the query is a plain class scan -- no
    endpoint-class WHERE filter needed.
    """
    return f"SELECT count(*) AS count FROM {canonical}"


_VERTEX_QUERIES = [VerifyQuery(label, _vertex_count(label)) for label in VERTEX_CLASSES]

_PERSON_MULTIVALUED = [
    VerifyQuery("Person_email", _person_multivalued_count("email")),
    VerifyQuery("Person_speaks", _person_multivalued_count("language")),
]

_EDGE_QUERIES = [VerifyQuery(canonical, _edge_count(canonical)) for canonical, _src, _dst in EDGE_DEFINITIONS]

VERIFY_QUERIES: list[VerifyQuery] = [*_VERTEX_QUERIES, *_PERSON_MULTIVALUED, *_EDGE_QUERIES]
