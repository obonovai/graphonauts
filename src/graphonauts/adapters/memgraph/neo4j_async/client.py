"""Memgraph async client over Bolt via the official Neo4j driver.

Memgraph implements the Bolt protocol, so the ``neo4j`` Python driver works
as-is. The single behavioural delta from ``adapters.neo4j.client.Neo4jClient``
is ``auth=None`` (Memgraph has no default authentication) and the host port
``7688`` so the adapter coexists with Neo4j's ``7687``.

Conforms to ``graphonauts.base.client.BaseClientAsync``.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, ClassVar, Literal

from neo4j import AsyncDriver, AsyncGraphDatabase, AsyncSession, ResultSummary


class MemgraphClient:
    """Async Memgraph client over Bolt."""

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "uri": "bolt://localhost:7688",
        }
        self.driver: AsyncDriver | None = None

    def connect(self) -> None:
        self.driver = AsyncGraphDatabase.driver(
            uri=self.config["uri"],
            auth=None,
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

        ``MemgraphServerTimer`` needs the summary's ``result_available_after``
        and ``result_consumed_after`` fields to compute server-side execution
        time. The protocol-conforming ``afetch`` consumes records and discards
        the summary; this sibling method preserves both. Records are
        materialised first via async iteration, then ``await result.consume()``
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
