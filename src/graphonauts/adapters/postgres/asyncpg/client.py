"""PostgreSQL async client (asyncpg) implementing ``BaseClientAsync``.

Communicates over the libpq binary protocol. This client backs the verify
count queries, the post-load schema and index DDL, and the benchmark's
catalog queries; the bulk-load path in ``load.py`` uses ``copy_to_table``
directly via the same pool.

asyncpg accepts only positional ``$1, $2, ...`` placeholders. The
``_translate_params`` helper rewrites Cypher-style ``$name`` placeholders so
the verify queries can use a single named-parameter convention regardless of
which DB they target.
"""

import re
from typing import Any, ClassVar, Literal

import asyncpg

_NAMED_PARAM_RE = re.compile(r"\$([a-zA-Z_][a-zA-Z_0-9]*)")


class PostgresClient:
    """Async PostgreSQL client backed by an ``asyncpg`` connection pool."""

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "localhost",
            "port": 5433,
            "user": "graphonaut",
            "password": "password",
            "database": "graphonaut",
        }
        self.pool: asyncpg.Pool | None = None

    def connect(self) -> None:
        # Pool must be created inside a running loop; we record intent only.
        self.pool = None

    async def aensure_pool(self) -> asyncpg.Pool:
        if self.pool is None:
            self.pool = await asyncpg.create_pool(
                host=self.config["host"],
                port=self.config["port"],
                user=self.config["user"],
                password=self.config["password"],
                database=self.config["database"],
                min_size=1,
                max_size=4,
            )
        return self.pool

    async def areconnect(self) -> None:
        await self.aclose()
        self.connect()
        await self.aensure_pool()

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        translated, args = _translate_params(query, params)
        pool = await self.aensure_pool()
        async with pool.acquire() as conn:
            return await conn.execute(translated, *args)

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        translated, args = _translate_params(query, params)
        pool = await self.aensure_pool()
        async with pool.acquire() as conn:
            records = await conn.fetch(translated, *args)
            return [dict(record) for record in records]

    async def aclose(self) -> None:
        if self.pool is not None:
            await self.pool.close()
            self.pool = None


def _translate_params(query: str, params: dict[str, Any] | None) -> tuple[str, list[Any]]:
    """Rewrite ``$name`` placeholders into asyncpg's ``$1, $2, ...`` form."""
    if not params:
        return query, []

    name_to_pos: dict[str, int] = {}
    args: list[Any] = []

    def repl(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in name_to_pos:
            if name not in params:
                raise KeyError(f"Query references unbound parameter: ${name}")
            name_to_pos[name] = len(name_to_pos) + 1
            args.append(params[name])
        return f"${name_to_pos[name]}"

    return _NAMED_PARAM_RE.sub(repl, query), args
