"""Dgraph verify queries -- DQL counts per type and per edge predicate.

Vertex types map to LDBC labels emitted via ``<dgraph.type>`` triples
during bulk; ``func: type(X)`` uses the engine's ``dgraph.type`` reverse
index to enumerate all nodes carrying that label.

Edge counts are the sum of ``count(<predicate>)`` across all subjects
that have at least one outgoing edge of that predicate. The pattern is:

    {
      var(func: has(<predicate>)) {
        n as count(<predicate>)
      }
      q() {
        count: sum(val(n))
      }
    }

This shape is repeated for every edge predicate and for the multi-valued
person string predicates (``email``, ``speaks``).

The harness in ``commands/verify.py`` reads ``records[0]["count"]`` from
each query's result; every query here aliases its scalar to ``count`` so
the contract holds (DQL aliases follow the standard ``alias : expr`` form
and are unrestricted apart from predicate-collision-within-a-block, which
doesn't apply here).
"""

from graphonauts.adapters.dgraph._shared.schema import EDGE_PREDICATES, VERTEX_TYPES
from graphonauts.base.verify import VerifyQuery


def _vertex_count_query(label: str) -> str:
    """Count of all nodes carrying ``<dgraph.type> "<label>"``.

    Single-block query at root: ``count(uid)`` over the resolved set is
    the standard DQL idiom (per ``dql/query/count.md``).
    """
    return f"""\
{{
  q(func: type({label})) {{
    count: count(uid)
  }}
}}
"""


def _edge_sum_query(predicate: str) -> str:
    """Sum of ``count(<predicate>)`` over every subject that has it.

    Two-block pattern (per ``dql/query/aggregation.md``): a ``var`` block
    binds the per-subject count to a value variable; an empty-func ``q()``
    block aggregates the value variable with ``sum``.
    """
    return f"""\
{{
  var(func: has({predicate})) {{
    n as count({predicate})
  }}
  q() {{
    count: sum(val(n))
  }}
}}
"""


_VERTEX_QUERIES = [VerifyQuery(label, _vertex_count_query(label)) for label in VERTEX_TYPES]

_PERSON_MULTIVALUED = [
    VerifyQuery("Person_email", _edge_sum_query("email")),
    VerifyQuery("Person_speaks", _edge_sum_query("speaks")),
]

_EDGE_QUERIES = [
    VerifyQuery(canonical_key, _edge_sum_query(predicate)) for predicate, canonical_key, _src, _dst in EDGE_PREDICATES
]

VERIFY_QUERIES: list[VerifyQuery] = [*_VERTEX_QUERIES, *_PERSON_MULTIVALUED, *_EDGE_QUERIES]
