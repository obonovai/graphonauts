"""neomodel OGM client adapter for Neo4j (sync).

neomodel is the most-popular Neo4j Python OGM. Sits on top of the
official ``neo4j`` Python driver -- same Bolt transport, same Cypher
in flight. Paired with the raw ``neo4j_sync`` adapter for the
headline OGM-tax measurement (see docs/architecture.md): same wire,
same engine, different client-side hydration path.
"""
