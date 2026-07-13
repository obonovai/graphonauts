"""Sync Neo4j OGM client over neomodel.

neomodel binds globally through ``neomodel.config.DATABASE_URL``;
the connection lives on a module-level singleton ``db`` that the
``StructuredNode`` machinery reaches through. This client sets the
URL on ``connect`` and clears it on ``close``; the singleton
naturally re-opens its driver on the next query.

The string-form ``fetch`` path runs raw Cypher through
``neomodel.db.cypher_query`` for protocol conformance, but the
canonical Q-S1 binding in ``queries.py`` is a callable that goes
through ``Person.nodes.get(...)`` -- which is the whole point of
this adapter: the OGM hydration step (StructuredNode instantiation
+ property descriptor materialisation) is the tax measured against
the raw sync driver.

``api_style = "sync"``. The neo4j package ships both surfaces;
neomodel uses the sync one. The async variant ``AsyncStructuredNode``
exists in neomodel 6.0+ but this adapter is not built on it.
"""

from typing import Any, ClassVar, Literal

import neomodel
from neomodel import config as neomodel_config

# neomodel.db is a module-level proxy that re-exports the active
# connection's driver and cypher_query surface; mypy doesn't see it
# in the package's __all__ but it's the project's intended entry.
neomodel_db: Any = neomodel.db  # type: ignore[attr-defined]


class Neo4jNeomodelClient:
    """Sync Neo4j OGM client over neomodel."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "uri": "bolt://localhost:7687",
            "user": "neo4j",
            "password": "password",
        }

    def connect(self) -> None:
        # neomodel parses DATABASE_URL in the form
        # bolt://<user>:<password>@<host>:<port>. Construct it from the
        # config dict so existing callers don't need to know the format.
        uri = self.config["uri"]
        scheme, rest = uri.split("://", 1)
        host_port = rest
        url = f"{scheme}://{self.config['user']}:{self.config['password']}@{host_port}"
        # neomodel_config exposes ``DATABASE_URL`` at runtime; mypy
        # reads the module as missing it because the override applies
        # to the whole package. The assignment is the documented
        # neomodel bootstrap path.
        neomodel_config.DATABASE_URL = url  # type: ignore[attr-defined]
        # Touch the singleton so the driver wakes up immediately rather
        # than lazily on the first query (consistent with raw clients'
        # behaviour and what the cold timing wants to measure).
        neomodel_db.set_connection(url=url)

    def reconnect(self) -> None:
        self.close()
        self.connect()

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        results, _ = neomodel_db.cypher_query(query, params or {})
        return results

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        results, columns = neomodel_db.cypher_query(query, params or {})
        return [dict(zip(columns, row, strict=True)) for row in results]

    def fetch_with_summary(
        self,
        query: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], Any]:
        """Run a Cypher query and return both records and a Bolt summary-shape duck.

        neomodel's ``cypher_query`` already discards the raw
        ``ResultSummary`` the driver returns; to expose the engine
        timing the timer needs, we open a session directly on the
        wrapped neo4j driver instead. ``neomodel.db.driver`` is the
        ``neo4j.Driver`` neomodel constructed from
        ``DATABASE_URL``.
        """
        driver = neomodel_db.driver
        with driver.session() as session:
            result = session.run(query, params)
            records = [record.data() for record in result]
            summary = result.consume()
            return records, summary

    def close(self) -> None:
        try:
            neomodel_db.close_connection()
        except Exception:
            # close_connection raises if no connection is open; the
            # measurement has already landed by then.
            pass
