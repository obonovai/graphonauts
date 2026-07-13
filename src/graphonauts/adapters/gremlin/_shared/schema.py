"""Groovy building blocks for the server-side TinkerGraph load.

The loader does not ship rows over the WebSocket: each load step submits one
self-contained Gremlin-Groovy script that reads a bind-mounted LDBC CSV file
inside the server JVM and mutates the embedded TinkerGraph directly
(``LOAD CSV`` performance, gremlinpython convenience). The reusable script
fragments live here so ``load.py`` stays a declarative list of steps.

**Date strings.** The source ``StringDateFormatter`` columns are ISO-8601
strings carrying an RFC-822-style ``+0000`` UTC offset
(``2010-02-14T15:32:10.447+0000``), with ``birthday`` as a plain UTC calendar
date (``1989-12-03``). On ingest the trailing ``+0000`` is rewritten to a ``Z``
suffix, byte-identical to what the ArangoDB loader stores
(``adapters/arangodb/load.py::_iso_zulu``): always millisecond precision with a
``Z`` suffix, e.g. ``2010-02-14T15:32:10.447Z``, and ``birthday`` stored
verbatim. The archive's fixed-width ``.sss`` milliseconds keep the ``.000`` for
whole seconds, preserving byte-parity -- which the lexical-order equivalence
between string comparison and instant comparison relies on.

**Cross-script state.** Gremlin Server sessionless requests share no
bindings, so scripts cannot pass HashMaps to each other; every edge script
rebuilds the id->vertex lookup maps it needs with one full ``graph.vertices()``
sweep (seconds, in-JVM). That is still orders of magnitude cheaper than per-row
``g.V().has(...)`` traversals for 17M edges.

**No TinkerGraph index -- deliberate.** ``graph.createIndex('id', Vertex.class)``
is intentionally NOT used. TinkerGraph's index is a type-strict HashMap:
``id`` values must be stored as ``Long`` (LDBC ids exceed int range), but
Gremlin-Groovy integer literals take the smallest fitting type, so a query
like ``has('Person','id',933)`` sends an ``Integer`` -- an index lookup would
silently return nothing, while the scan path compares numbers type-agnostically
(NumberHelper). Correctness beats speed here; full label scans over an
in-memory SF1 graph are fast enough for the eval workload.
"""

from graphonauts.adapters.gremlin import CONTAINER_IMPORT_PATH, CSV_VARIANT

DATASET_CONTAINER_ROOT: str = f"{CONTAINER_IMPORT_PATH}/sf1/social_network-sf1-{CSV_VARIANT}"
"""Dataset directory as seen from inside the gremlin-server container."""

GROOVY_DATE_PREAMBLE: str = """
def iso  = { s -> (s as String).replace('+0000', 'Z') }
def isoD = { s -> s as String }
""".strip()

CLEAR_SCRIPT: str = """
graph.clear()
[['ok': true]]
""".strip()

MOUNT_PROBE_SCRIPT: str = f"""
[['readable': new File('{DATASET_CONTAINER_ROOT}/dynamic/person_0_0.csv').canRead()]]
""".strip()

# HashMap initial capacities sized so SF1 cardinalities stay under the 0.75
# load factor (Person 9,892; Place 1,460; Organisation 7,955; Tag 16,080;
# TagClass 71; Forum 90,492; Post 1,003,605; Comment 2,052,169).
_MAP_CAPACITY: dict[str, int] = {
    "Person": 16_384,
    "Place": 4_096,
    "Organisation": 16_384,
    "Tag": 32_768,
    "TagClass": 128,
    "Forum": 131_072,
    "Post": 2_097_152,
    "Comment": 4_194_304,
}


def map_name(label: str) -> str:
    """Groovy variable name of the id->vertex lookup map for ``label``."""
    return f"{label.lower()}ById"


def vertex_map_prepass(*labels: str) -> str:
    """Groovy block building id->vertex HashMaps for ``labels`` in one sweep."""
    decls = "\n".join(f"def {map_name(label)} = new HashMap({_MAP_CAPACITY[label]})" for label in labels)
    cases = "\n".join(f"        case '{label}': {map_name(label)}[v.value('id')] = v; break" for label in labels)
    return f"""{decls}
graph.vertices().each {{ v ->
    switch (v.label()) {{
{cases}
    }}
}}"""
