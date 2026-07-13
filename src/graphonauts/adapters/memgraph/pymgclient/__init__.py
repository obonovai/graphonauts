"""pymgclient sync client adapter -- Memgraph's official C client.

DB-API 2.0 compliant (``mgclient.connect`` returns a ``Connection``;
each ``Connection.cursor()`` runs ``execute`` / ``fetchall``). Pairs
with the existing Bolt-via-neo4j-async adapter for the cross-driver
comparison: same engine, same Cypher, different wire library
(mgclient's hand-rolled C vs the neo4j driver's Bolt
implementation).

The library is DB-API 2.0; it has no result-summary surface (no
server-reported execution time), so the Memgraph sync server timer
falls back to a ``perf_counter`` wire-trip proxy. Same trade-off
the OrientDB binary adapter makes.
"""
