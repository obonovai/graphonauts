"""Neo4j async client -- the official ``neo4j`` Python driver in async mode.

Conforms to ``BaseClientAsync`` (native async stays native async; see
docs/architecture.md). The sync client (``neo4j_sync``) and the ``neomodel``
OGM ship as separate adapter packages under ``adapters/neo4j/``.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, ClassVar, Literal

from neo4j import AsyncDriver, AsyncGraphDatabase, AsyncSession, ResultSummary


class Neo4jClient:
    """Async Neo4j client over Bolt."""

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "uri": "bolt://localhost:7687",
            "user": "neo4j",
            "password": "password",
        }
        self.driver: AsyncDriver | None = None

    def connect(self) -> None:
        self.driver = AsyncGraphDatabase.driver(
            uri=self.config["uri"],
            auth=(self.config["user"], self.config["password"]),
        )

    async def areconnect(self) -> None:
        await self.aclose()
        self.connect()

    @asynccontextmanager
    async def asession(self) -> AsyncIterator[AsyncSession]:
        if not self.driver:
            raise RuntimeError("Driver is not connected. Call 'connect()' first.")
        async with self.driver.session() as session:
            yield session

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        async with self.asession() as session:
            result = await session.run(query, params)
            return await result.consume()

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        async with self.asession() as session:
            result = await session.run(query, params)
            return [record.data() async for record in result]

    async def afetch_with_summary(
        self,
        query: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], ResultSummary]:
        """Run a query and return both the records and the Bolt ``ResultSummary``.

        ``Neo4jServerTimer`` needs the summary's ``result_available_after`` and
        ``result_consumed_after`` fields to compute server-side execution time.
        The protocol-conforming ``afetch`` consumes records and discards the
        summary; this sibling method preserves both. Records are materialised
        first (async iteration on ``result``), then ``await result.consume()``
        returns the summary the server emitted after the last record.
        """
        async with self.asession() as session:
            result = await session.run(query, params)
            records = [record.data() async for record in result]
            summary = await result.consume()
            return records, summary

    async def aclose(self) -> None:
        if self.driver:
            await self.driver.close()
            self.driver = None
