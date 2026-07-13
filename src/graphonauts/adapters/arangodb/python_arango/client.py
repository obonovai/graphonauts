"""Sync ArangoDB client over the official ``python-arango`` driver.

Mirrors the async ``ArangoDBClient`` shape: construction is cheap,
``connect()`` builds the HTTP client, and the first ``fetch`` /
``execute`` lazily acquires the database handle (creating the DB if
needed). ``aql.execute`` returns a cursor whose ``.statistics``
field carries the same ``execution_time`` the timer's
``measure_sync`` reads -- the engine reports the same number
regardless of which transport delivered the request.

The database handle is exposed at ``client.db`` so
``ArangoDBServerTimer.measure_sync`` can drive the cursor directly
and read its stats; ``fetch`` itself can drain the cursor in one
shot since the simple read path doesn't need the stats.
"""

from typing import Any, ClassVar, Literal, cast

from arango.client import ArangoClient as _ArangoClient
from arango.cursor import Cursor
from arango.database import StandardDatabase


class ArangoDBSyncClient:
    """Sync ArangoDB client over python-arango."""

    api_style: ClassVar[Literal["sync"]] = "sync"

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
        """Build the HTTP client and acquire the database handle.

        Synchronous DB-existence check + create mirrors the
        async adapter's ``aconnect`` logic exactly.
        """
        if self.client is None:
            self.client = _ArangoClient(hosts=self.config["host"])
        sys_db = self.client.db(
            "_system",
            username=self.config["username"],
            password=self.config["password"],
        )
        db_name = self.config["db_name"]
        if not sys_db.has_database(db_name):
            sys_db.create_database(db_name)
        self.db = self.client.db(
            db_name,
            username=self.config["username"],
            password=self.config["password"],
        )

    def reconnect(self) -> None:
        self.close()
        self.connect()

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        if self.db is None:
            self.connect()
        assert self.db is not None
        # python-arango's aql.execute is typed as
        # ``Cursor | AsyncJob[Cursor] | BatchJob[Cursor] | None``;
        # the synchronous path always returns a Cursor.
        cursor = cast(Cursor, self.db.aql.execute(query, bind_vars=params or {}))
        # Drain to enforce execution; the result is discarded.
        for _ in cursor:
            pass

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if self.db is None:
            self.connect()
        assert self.db is not None
        cursor = cast(Cursor, self.db.aql.execute(query, bind_vars=params or {}))
        return list(cursor)

    def close(self) -> None:
        if self.client is not None:
            self.client.close()
        self.client = None
        self.db = None
