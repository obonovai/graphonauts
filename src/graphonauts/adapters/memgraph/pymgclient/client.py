"""Sync Memgraph client over the official ``mgclient`` C library.

``mgclient`` is DB-API 2.0: connections are cheap, cursors are
short-lived, ``execute`` issues the Cypher and ``fetchall`` drains
the result. Each call into ``fetch`` opens and closes a cursor so
errors don't leak state across queries -- mirrors what the neo4j
sync driver does via its session context manager.

Memgraph parameter binding uses Cypher's ``$name`` syntax natively
on the wire; mgclient's ``execute(query, params)`` forwards the
dict straight through, so the canonical Q-S1 string from the
neo4j async / sync adapters works unchanged.

The cursor returns plain tuples in ``fetchall``; the ``description``
attribute carries the column names. ``_rows_as_dicts`` zips them
into the dict shape the runner and cross-DB equivalence comparisons
expect.
"""

from typing import Any, ClassVar, Literal

import mgclient


class MemgraphPymgClient:
    """Sync Memgraph client over mgclient (DB-API 2.0)."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "localhost",
            "port": 7688,
        }
        self._connection: mgclient.Connection | None = None

    def connect(self) -> None:
        self._connection = mgclient.connect(
            host=self.config["host"],
            port=self.config["port"],
        )
        # Disable lazy execution so each .execute() actually round-trips
        # immediately; DB-API 2.0 default is to defer until the first
        # fetch but that makes timing measurements confusing.
        self._connection.autocommit = True

    def reconnect(self) -> None:
        self.close()
        self.connect()

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        if self._connection is None:
            self.connect()
        assert self._connection is not None
        cursor = self._connection.cursor()
        try:
            cursor.execute(query, params)
        finally:
            cursor.close()

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if self._connection is None:
            self.connect()
        assert self._connection is not None
        cursor = self._connection.cursor()
        try:
            cursor.execute(query, params)
            rows = cursor.fetchall()
            columns = [col.name for col in (cursor.description or [])]
        finally:
            cursor.close()
        return [dict(zip(columns, row, strict=True)) for row in rows]

    def close(self) -> None:
        if self._connection is not None:
            try:
                self._connection.close()
            except Exception:
                # Driver may raise if the connection has already been
                # torn down server-side; the measurement has already
                # landed by the time the runner calls close().
                pass
        self._connection = None
