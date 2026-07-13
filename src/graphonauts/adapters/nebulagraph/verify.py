"""NebulaGraph verify queries -- one per LDBC entity, all backed by SHOW STATS.

Each ``VerifyQuery`` carries a ``STAT:<entity>`` sentinel rather than literal
nGQL. The NebulaGraphClient detects the sentinel, runs ``SHOW STATS`` once
on the first sentinel call (caching the per-entity ``Count`` column), and
answers every subsequent sentinel from cache. The result shape returned
to the verify harness is the same ``[{"count": int}]`` other adapters
produce from explicit per-entity COUNT queries -- the harness itself stays
adapter-agnostic.

This approach replaces the 31 separate ``LOOKUP ON <entity> | YIELD
count(*)`` queries the obvious translation would produce. ``LOOKUP``
requires an empty-key index on every tag and edge, and each of those would
need its own ``REBUILD INDEX`` job after data ingest -- 31 jobs serially,
several minutes of wall-clock that contribute nothing to the
post-Phase-2c benchmark. ``SHOW STATS`` is one storage-layer job (already
run by the loader's ``SUBMIT JOB STATS``) and one cheap read.

Person.email and Person.speaks are LDBC junction-table entities that only
exist as standalone CSVs in the ``CsvMergeForeign`` variant. The
``CsvCompositeMergeForeign-StringDateFormatter`` archive this adapter loads
inlines them as semicolon-joined STRING columns on the Person tag, so no
per-junction count is meaningful -- they are excluded from VERIFY_QUERIES.
The verify harness treats this absence the same way it treats Neo4j and
ArangoDB (also CompositeMergeForeign): the entity is simply missing from
the result table.
"""

from graphonauts.base.ldbc_snb import EDGE_TYPES, VERTEX_LABELS
from graphonauts.base.verify import VerifyQuery

VERIFY_QUERIES: list[VerifyQuery] = [
    *(VerifyQuery(label, f"STAT:{label}") for label in VERTEX_LABELS),
    *(VerifyQuery(edge, f"STAT:{edge}") for edge in EDGE_TYPES),
]
