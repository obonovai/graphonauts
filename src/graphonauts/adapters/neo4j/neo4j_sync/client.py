"""Neo4j sync client over the official ``neo4j`` Python driver.

Pairs with ``adapters/neo4j/neo4j_async`` -- same library, same
Cypher syntax, same Bolt transport. The differentiator is the
synchronous surface: ``connect`` / ``reconnect`` / ``execute`` /
``fetch`` / ``close`` rather than their ``a``-prefixed siblings.

``fetch_with_summary`` is added for the
``Neo4jServerTimer.measure_sync`` path: the timer needs both the
records and the ``ResultSummary`` (Bolt-reported
``result_available_after`` + ``result_consumed_after`` for engine-
side timing). The neomodel OGM client is a separate class that
exposes its own ``fetch_with_summary`` over the wrapped driver, so
the OGM-tax measurement runs through the same server timer.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, ClassVar, Literal

from neo4j import Driver, GraphDatabase, ResultSummary, Session


class Neo4jSyncClient:
    """Sync Neo4j client over Bolt."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "uri": "bolt://localhost:7687",
            "user": "neo4j",
            "password": "password",
        }
        self.driver: Driver | None = None

    def connect(self) -> None:
        self.driver = GraphDatabase.driver(
            uri=self.config["uri"],
            auth=(self.config["user"], self.config["password"]),
        )

    def reconnect(self) -> None:
        self.close()
        self.connect()

    @contextmanager
    def session(self) -> Iterator[Session]:
        if not self.driver:
            raise RuntimeError("Driver is not connected. Call 'connect()' first.")
        with self.driver.session() as session:
            yield session

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        with self.session() as session:
            result = session.run(query, params)
            return result.consume()

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        with self.session() as session:
            result = session.run(query, params)
            return [record.data() for record in result]

    def fetch_with_summary(
        self,
        query: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], ResultSummary]:
        """Run a query and return both records and ``ResultSummary``.

        Used by :class:`Neo4jServerTimer.measure_sync` to read the
        Bolt-reported ``result_available_after`` /
        ``result_consumed_after`` fields.
        """
        with self.session() as session:
            result = session.run(query, params)
            records = [record.data() for record in result]
            summary = result.consume()
            return records, summary

    def close(self) -> None:
        if self.driver:
            self.driver.close()
            self.driver = None
