"""OrientDB async REST client built on ``aiohttp``.

Uses OrientDB's ``/command/{db}/sql`` HTTP endpoint to issue SQL
statements. The endpoint accepts a JSON body with ``command`` and
``parameters`` fields (OrientDB v2.2+); named ``:placeholder``
parameters bind through that ``parameters`` dict the same way the
binary protocol's typed-map parameters do, so the canonical Q-S1
query string is shared verbatim with the ``aioorient`` adapter --
only the transport differs.

Authentication is HTTP Basic against the OrientDB ``OUser`` record
seeded by the ``aioorient`` adapter on first load; this adapter
assumes the database already exists (created by the load step) and
does not attempt to bootstrap it. Running this adapter against an
unloaded database fails with a 401 / 404 rather than silently
creating a wrong-shaped DB.

The ``aiohttp.ClientSession`` is opened lazily on first I/O so the
synchronous ``connect()`` hook stays no-op-compatible with the
framework's protocol (the actual TCP handshake happens inside the
running event loop). One session is reused across the warm window;
the runner's ``areconnect()`` between cold and warm is what makes
the cold measurement honest.
"""

from typing import Any, ClassVar, Literal

import aiohttp


class OrientDBRestClient:
    """Async OrientDB client over the HTTP REST API."""

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "http://localhost:2480",
            "db_name": "graphonauts",
            "db_user": "admin",
            "db_password": "admin",
        }
        self._session: aiohttp.ClientSession | None = None

    def connect(self) -> None:
        """No-op marker satisfying the synchronous-``connect`` contract.

        ``aiohttp.ClientSession`` must be constructed inside a running
        event loop; deferring to :meth:`aensure_session` keeps the
        creation lazy.
        """
        return None

    async def aensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            auth = aiohttp.BasicAuth(self.config["db_user"], self.config["db_password"])
            self._session = aiohttp.ClientSession(auth=auth)
        return self._session

    async def areconnect(self) -> None:
        await self.aclose()
        await self.aensure_session()

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        """Execute a non-idempotent SQL statement.

        REST's ``/command`` endpoint accepts both reads and writes;
        ``aexecute`` and ``afetch`` differ only in whether the caller
        consumes the response body.
        """
        await self._post_command(query, params)

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Execute a query and return the result rows.

        OrientDB JSON responses wrap rows in a top-level ``result``
        array. Each row may include the metadata fields ``@type``,
        ``@class``, ``@rid``, ``@version`` alongside the projected
        columns, plus OrientDB's synthetic ``_$$$ORDER_BY_ALIAS$$$_N``
        sort-key columns; both are stripped here so cross-DB result
        equivalence comparisons see the same shape as the binary
        adapter's row dicts.
        """
        payload = await self._post_command(query, params)
        rows: list[dict[str, Any]] = payload.get("result", []) or []
        return [{k: v for k, v in row.items() if not k.startswith(("@", "_$"))} for row in rows]

    async def aclose(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _post_command(self, query: str, params: dict[str, Any] | None) -> dict[str, Any]:
        session = await self.aensure_session()
        url = f"{self.config['host']}/command/{self.config['db_name']}/sql"
        body: dict[str, Any] = {"command": query}
        if params:
            body["parameters"] = params
        async with session.post(url, json=body) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise RuntimeError(f"OrientDB REST {resp.status} for {query!r}: {text[:500]}")
            if not text:
                return {}
            data: dict[str, Any] = await resp.json(content_type=None)
            return data
