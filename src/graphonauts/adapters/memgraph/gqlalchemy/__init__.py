"""gqlalchemy OGM client adapter for Memgraph (sync).

Memgraph's own OGM. Sits on top of pymgclient: ``gqlalchemy.Memgraph``
wraps a ``mgclient.Connection``, ``Node`` subclasses bind labels +
typed properties, and the ``QueryBuilder`` chain (``match().node().
where().return_().execute()``) emits Cypher under the hood. Paired
with the raw ``pymgclient`` adapter for the OGM-tax measurement:
same wire, same engine, same Cypher -- the OGM layer is the only
differing variable.

Same observability gap as pymgclient -- mgclient doesn't surface
server-side execution time, so the Memgraph sync timer uses a
``perf_counter`` proxy. The proxy includes both the OGM's Python
overhead (query-builder chain construction, instance hydration) and
the wire round-trip; the gap vs raw pymgclient's proxy is exactly
the OGM tax this adapter measures.
"""
