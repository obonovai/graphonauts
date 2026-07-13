"""nebula3-python wrapped as a ``BaseClientAsync``.

The project rule is that sync stays sync and async stays async, with the
explicit exception that NebulaGraph -- whose official client
``nebula3-python`` ships no native async surface -- is bridged via
``asyncio.to_thread``. This client is *that* bridge in the most literal
form: the verify command's harness is async, so each nebula3 call runs on
a worker thread to keep the asyncio loop responsive.

This client is used by the loader for pre-importer cluster checks (``SHOW
HOSTS`` until storaged are ONLINE), the post-importer index DDL +
``REBUILD INDEX`` polling, and ``SUBMIT JOB STATS``; by the verify
command's harness for the per-entity count queries; and as the
``nebula3_wrapped_async`` benchmark client registered in ``CLIENTS``. It
shares the same ``nebula3-python`` underneath as the native-sync
``nebula3_sync`` sibling, differing only in that every call is bridged
onto the asyncio loop.

**``SHOW STATS`` cache.** NebulaGraph's verify-time count of choice is
``SUBMIT JOB STATS`` (run once, asynchronously, in the loader) followed by
``SHOW STATS`` (single result set listing every tag and edge count). The
verify harness iterates per-entity ``VerifyQuery`` entries calling
``afetch(query)`` for each; running ``SHOW STATS`` 31 times is wasteful
since the result set is identical every call. This client caches the
first ``SHOW STATS`` payload in a per-entity dict and answers the
sentinel-prefixed query ``"STAT:<entity>"`` from the cache, returning the
single-row shape the harness expects: ``[{"count": int}]``.

The sentinel-prefix protocol is local to this DB's verify wiring -- it is
not a general client feature -- but living inside the client lets the
verify harness stay shared across adapters and unaware of the
NebulaGraph-specific stats workflow.
"""

import asyncio
from datetime import UTC, date, datetime
from typing import Any, ClassVar, Literal

import nebula3.Config as nebula_config
import nebula3.gclient.net as nebula_net

from graphonauts.adapters.nebulagraph import (
    GRAPHD_HOST,
    GRAPHD_PORT,
    PASSWORD,
    SPACE_NAME,
    USERNAME,
)

# Sentinel prefix the verify queries use: ``"STAT:Person"`` resolves to the
# cached ``SHOW STATS`` row for the ``Person`` tag.
_STAT_PREFIX = "STAT:"


class NebulaGraphClient:
    """Async-fronted nebula3-python client.

    Construction is cheap (no network I/O); ``connect()`` is a no-op for
    protocol compatibility, and ``ConnectionPool.init`` is deferred to the
    first awaited call. This lets the verify command call ``connect()``
    synchronously without blocking on a TCP handshake the user has not
    explicitly initiated.
    """

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self) -> None:
        self._pool: nebula_net.ConnectionPool | None = None
        self._stats_cache: dict[str, int] | None = None
        # When True, every session opens with ``USE <SPACE_NAME>``. The
        # loader flips this to False during the cluster-readiness phase
        # before the importer has created the space, and flips it back to
        # True before any per-space query runs.
        self._use_space: bool = True

    # ------------------------------------------------------------------
    # BaseClientAsync protocol
    # ------------------------------------------------------------------

    def connect(self) -> None:
        """Protocol hook -- no network I/O. See class docstring."""

    async def areconnect(self) -> None:
        await self.aclose()
        self._pool = None
        self._stats_cache = None
        await self._ensure_pool()

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> None:
        await self._run_ngql(query, params, return_rows=False)

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if query.startswith(_STAT_PREFIX):
            entity = query[len(_STAT_PREFIX) :]
            return await self._fetch_stat(entity)
        return await self._run_ngql(query, params, return_rows=True)

    async def aclose(self) -> None:
        if self._pool is not None:
            pool = self._pool
            self._pool = None
            await asyncio.to_thread(pool.close)

    # ------------------------------------------------------------------
    # Loader-side hooks (not part of the protocol; used by NebulaGraphLoader)
    # ------------------------------------------------------------------

    def set_use_space(self, use_space: bool) -> None:
        """Toggle the per-session ``USE <space>`` preamble.

        Some pre-load queries (``SHOW HOSTS``) run before the space exists;
        they need this set to False so the ``USE`` does not fail. The
        loader flips it back to True once the importer's
        ``manager.hooks.before`` has created the space.
        """
        if self._use_space != use_space:
            self._use_space = use_space
            self._stats_cache = None

    def invalidate_stats_cache(self) -> None:
        """Drop the cached ``SHOW STATS`` so the next ``STAT:`` query refetches."""
        self._stats_cache = None

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    async def _ensure_pool(self) -> None:
        if self._pool is not None:
            return

        def _init() -> nebula_net.ConnectionPool:
            pool = nebula_net.ConnectionPool()
            config = nebula_config.Config()
            config.max_connection_pool_size = 10
            ok = pool.init([(GRAPHD_HOST, GRAPHD_PORT)], config)
            if not ok:
                raise RuntimeError(f"NebulaGraph ConnectionPool failed to init against {GRAPHD_HOST}:{GRAPHD_PORT}")
            return pool

        self._pool = await asyncio.to_thread(_init)

    async def _run_ngql(
        self,
        query: str,
        params: dict[str, Any] | None,
        *,
        return_rows: bool,
    ) -> list[dict[str, Any]]:
        await self._ensure_pool()
        assert self._pool is not None
        pool = self._pool
        use_space = self._use_space

        def _execute() -> list[dict[str, Any]]:
            with pool.session_context(USERNAME, PASSWORD) as session:
                if use_space:
                    _check(session.execute(f"USE {SPACE_NAME}"))
                if params:
                    result = session.execute_parameter(query, params)
                else:
                    result = session.execute(query)
                _check(result)
                if not return_rows:
                    return []
                return _result_to_dicts(result)

        return await asyncio.to_thread(_execute)

    async def _fetch_stat(self, entity: str) -> list[dict[str, Any]]:
        if self._stats_cache is None:
            rows = await self._run_ngql("SHOW STATS", None, return_rows=True)
            # SHOW STATS columns are ``Type`` (Tag | Edge | Space), ``Name``
            # (tag/edge identifier), and ``Count``. The Space row is the
            # vertex/edge totals and is ignored here -- we only care about
            # per-entity counts. Keys are normalised via the column-name
            # lookup ``_result_to_dicts`` performs.
            cache: dict[str, int] = {}
            for row in rows:
                row_type = row.get("Type")
                name = row.get("Name")
                count = row.get("Count")
                if row_type in ("Tag", "Edge") and isinstance(name, str) and isinstance(count, int):
                    cache[name] = count
            self._stats_cache = cache

        count = self._stats_cache.get(entity, 0)
        return [{"count": count}]


def _check(result: Any) -> None:
    """Raise ``RuntimeError`` if the nGQL result reports a server-side failure."""
    if not result.is_succeeded():
        raise RuntimeError(f"NebulaGraph query failed: [{result.error_code()}] {result.error_msg()}")


def _result_to_dicts(result: Any) -> list[dict[str, Any]]:
    """Convert a nebula3 ``ResultSet`` into ``list[dict[str, Any]]``.

    Each row's columns are addressed by name (``result.keys()`` returns the
    column-name list, ``result.row_values(i)`` returns the i-th row's
    ``ValueWrapper`` list). Each ``ValueWrapper`` is unwrapped into a native
    Python value via the typed accessors -- the wrapper exposes
    ``.is_int()`` / ``.as_int()``, ``.is_string()`` / ``.as_string()``,
    and so on; we walk this small union here rather than relying on the
    library's experimental ``cast_primitive`` shortcut, which has changed
    shape across patch releases.
    """
    keys = result.keys()
    rows: list[dict[str, Any]] = []
    for row_idx in range(result.row_size()):
        wrappers = result.row_values(row_idx)
        rows.append({key: _unwrap(wrappers[i]) for i, key in enumerate(keys)})
    return rows


def _unwrap(value: Any) -> Any:
    """Strip a ``ValueWrapper`` into a primitive Python value.

    Order matters: ``is_int()`` and ``is_string()`` are mutually exclusive
    but checking the most likely types first keeps the common path short.
    Falls back to ``str(value)`` for types not covered here (Vertex /
    Edge / Path / GeographyValue) -- the load + verify paths never produce
    these, so a printable representation is enough if they show up.
    """
    if value.is_null() or value.is_empty():
        return None
    if value.is_int():
        return value.as_int()
    if value.is_string():
        return value.as_string()
    if value.is_bool():
        return value.as_bool()
    if value.is_double():
        return value.as_double()
    if value.is_date():
        d = value.as_date()
        return date(d.get_year(), d.get_month(), d.get_day())
    if value.is_datetime():
        # NebulaGraph stores DATETIME internally in UTC and returns UTC-normalised
        # components (the containers run TZ=UTC); rebuild a native aware datetime
        # so the comparison layer folds it to epoch-ms like every other engine,
        # rather than seeing a nebula-specific DateTimeWrapper it can't normalise.
        dt = value.as_datetime()
        return datetime(
            dt.get_year(),
            dt.get_month(),
            dt.get_day(),
            dt.get_hour(),
            dt.get_minute(),
            dt.get_sec(),
            dt.get_microsec(),
            tzinfo=UTC,
        )
    return str(value)
