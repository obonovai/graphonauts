"""ArangoDB async client over the HTTP REST API.

Built on ``python-arango-async`` -- the official async port of
``python-arango`` that uses ``aiohttp`` under the hood, satisfying the
``BaseClientAsync`` protocol: a native async driver stays native async,
with no ``asyncio.to_thread`` wrappers (see docs/architecture.md,
"Sync stays sync, async stays async").

Connection initialisation is two-phase to honour the protocol's synchronous
``connect()``:

- ``connect()`` constructs the ``ArangoClient`` (no I/O).
- ``aconnect()`` acquires the database handle, creating the database on
  ``_system`` if it doesn't exist. Idempotent and lazily called by
  ``aexecute`` / ``afetch`` if the user only invoked ``connect()``.

A handful of loader-only helpers wrap commonly-used Database/Collection
methods so the loader code stays compact: create/drop a collection
(``acreate_collection`` / ``adrop_collection``), add an index
(``aadd_index``), and create/drop the named graph (``acreate_graph`` /
``adrop_graph``).
"""

from typing import Any, ClassVar, Literal

from aiohttp import ClientTimeout
from arangoasync import ArangoClient as _ArangoClient
from arangoasync.auth import Auth
from arangoasync.database import StandardDatabase
from arangoasync.http import AioHTTPClient as _AioHTTPClient
from arangoasync.typings import CollectionType


class ArangoDBClient:
    """Async ArangoDB client backed by ``python-arango-async``."""

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "http://localhost:8529",
            "username": "root",
            "password": "password",
            "db_name": "graphonauts",
        }
        self.client: _ArangoClient | None = None
        self.db: StandardDatabase | None = None

    def connect(self) -> None:
        """Construct the HTTP client. No network I/O."""
        http_client = _AioHTTPClient(timeout=ClientTimeout(total=900))
        self.client = _ArangoClient(hosts=self.config["host"], http_client=http_client)

    async def aconnect(self) -> None:
        """Acquire the database handle, creating the DB on ``_system`` if needed."""
        if self.db is not None:
            return
        if not self.client:
            self.connect()
        assert self.client is not None

        auth = Auth(username=self.config["username"], password=self.config["password"])
        sys_db = await self.client.db("_system", auth=auth)
        db_name = self.config["db_name"]
        if not await sys_db.has_database(db_name):
            await sys_db.create_database(db_name)
        self.db = await self.client.db(db_name, auth=auth)

    async def areconnect(self) -> None:
        await self.aclose()
        await self.aconnect()

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        cursor = await self.db.aql.execute(query, bind_vars=params or {})
        async for _ in cursor:
            pass

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        cursor = await self.db.aql.execute(query, bind_vars=params or {})
        return [doc async for doc in cursor]

    async def aclose(self) -> None:
        if self.client:
            await self.client.close()
            self.client = None
            self.db = None

    # --- Loader-only helpers ---

    async def acreate_collection(self, name: str, edge: bool = False) -> None:
        """Create a document or edge collection."""
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        col_type = CollectionType.EDGE if edge else CollectionType.DOCUMENT
        await self.db.create_collection(name, col_type=col_type)

    async def aadd_index(self, collection: str, index_type: str, fields: list[str]) -> None:
        """Add an index of the given type on the named fields."""
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        col = self.db.collection(collection)
        await col.add_index(type=index_type, fields=fields)

    async def adrop_collection(self, name: str) -> None:
        """Drop a collection if it exists."""
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        await self.db.delete_collection(name, ignore_missing=True)

    async def acreate_graph(self, name: str, edge_definitions: list[dict[str, Any]]) -> None:
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        await self.db.create_graph(name, edge_definitions=edge_definitions)

    async def adrop_graph(self, name: str) -> None:
        if not self.db:
            await self.aconnect()
        assert self.db is not None
        await self.db.delete_graph(name, ignore_missing=True, drop_collections=False)
