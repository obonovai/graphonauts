"""Native-sync nebula3-python client.

Pairs with ``adapters/nebulagraph/nebula3_wrapped_async`` -- same
library, same Thrift transport, same nGQL. The differentiator is the
synchronous surface: ``connect`` / ``reconnect`` / ``execute`` /
``fetch`` / ``close`` rather than their ``a``-prefixed siblings, and
no ``asyncio.to_thread`` bridge inside the call path. The wrapping
cost the async sibling pays is exactly the gap between the two
adapters' benchmark numbers; this client is the baseline that gap
measures against.

``fetch_with_latency`` is added for the
``NebulaGraphServerTimer.measure_sync`` path: the timer needs both
the rows and the graphd-reported ``latency_in_us`` field on the
``ResultSet`` (the same engine-side timing source the async path
exposes), and a single client-side method that returns both keeps
the timer's narrow ``client._pool`` coupling out of the sync timer
branch.

This adapter is benchmark-only. The loader and verify command run
through ``nebula3_wrapped_async`` (the package's ``DEFAULT_CLIENT``)
because they live on the async harness, so the ``SHOW STATS`` cache
that the verify-side ``STAT:<entity>`` sentinel reads through is
not duplicated here -- the sync client is never asked for it.
"""

import contextlib
from collections.abc import Iterator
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


class NebulaGraphSyncClient:
    """Sync nebula3-python client over the graphd Thrift port."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self) -> None:
        self._pool: nebula_net.ConnectionPool | None = None

    # ------------------------------------------------------------------
    # BaseClientSync protocol
    # ------------------------------------------------------------------

    def connect(self) -> None:
        """Initialise the ConnectionPool.

        Unlike the wrapped-async sibling -- which defers pool init to
        the first awaited call so the protocol's synchronous
        ``connect`` hook stays free of TCP work -- the sync surface
        has no equivalent ergonomic constraint and the runner expects
        ``connect`` to leave the client ready to fetch. The init is
        therefore eager here.
        """
        self._ensure_pool()

    def reconnect(self) -> None:
        self.close()
        self._ensure_pool()

    def execute(self, query: str, params: dict[str, Any] | None = None) -> None:
        self._run_ngql(query, params, return_rows=False)

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        return self._run_ngql(query, params, return_rows=True)

    def fetch_with_latency(
        self,
        query: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[float, list[dict[str, Any]]]:
        """Run a query and return ``(elapsed_s, rows)``.

        ``elapsed_s`` is graphd's ``ResultSet.latency_in_us`` divided
        by 1e6 -- the same engine-time channel the async sibling's
        server timer uses for string-form queries. Mirrors
        :meth:`Neo4jSyncClient.fetch_with_summary` so the per-adapter
        sync timer stays a thin wrapper.
        """
        self._ensure_pool()
        assert self._pool is not None
        with self._session() as session:
            if params:
                result = session.execute_parameter(query, params)
            else:
                result = session.execute(query)
            _check(result)
            latency_us = result.latency()
            rows = _result_to_dicts(result)
            return latency_us / 1e6, rows

    def close(self) -> None:
        if self._pool is not None:
            pool = self._pool
            self._pool = None
            pool.close()

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _ensure_pool(self) -> None:
        if self._pool is not None:
            return
        pool = nebula_net.ConnectionPool()
        config = nebula_config.Config()
        config.max_connection_pool_size = 10
        ok = pool.init([(GRAPHD_HOST, GRAPHD_PORT)], config)
        if not ok:
            raise RuntimeError(f"NebulaGraph ConnectionPool failed to init against {GRAPHD_HOST}:{GRAPHD_PORT}")
        self._pool = pool

    @contextlib.contextmanager
    def _session(self) -> Iterator[Any]:
        """Open a graphd session and apply the per-session ``USE <space>``.

        The wrapped-async sibling exposes a mutable ``_use_space``
        toggle that the loader flips off during the pre-space
        readiness phase. The sync client is benchmark-only -- the
        space always exists at the time queries run -- so the
        preamble is unconditional, keeping the session boilerplate
        a single small block.
        """
        assert self._pool is not None
        with self._pool.session_context(USERNAME, PASSWORD) as session:
            _check(session.execute(f"USE {SPACE_NAME}"))
            yield session

    def _run_ngql(
        self,
        query: str,
        params: dict[str, Any] | None,
        *,
        return_rows: bool,
    ) -> list[dict[str, Any]]:
        self._ensure_pool()
        with self._session() as session:
            if params:
                result = session.execute_parameter(query, params)
            else:
                result = session.execute(query)
            _check(result)
            if not return_rows:
                return []
            return _result_to_dicts(result)


def _check(result: Any) -> None:
    """Raise ``RuntimeError`` if the nGQL result reports a server-side failure."""
    if not result.is_succeeded():
        raise RuntimeError(f"NebulaGraph query failed: [{result.error_code()}] {result.error_msg()}")


def _result_to_dicts(result: Any) -> list[dict[str, Any]]:
    """Convert a nebula3 ``ResultSet`` into ``list[dict[str, Any]]``.

    Each row's columns are addressed by name (``result.keys()`` returns
    the column-name list, ``result.row_values(i)`` returns the i-th
    row's ``ValueWrapper`` list). Each ``ValueWrapper`` is unwrapped
    into a native Python value via the typed accessors; the helper
    mirrors the one used by the wrapped-async client and the server
    timer so the row shape is identical across the two surfaces.
    """
    keys = result.keys()
    rows: list[dict[str, Any]] = []
    for row_idx in range(result.row_size()):
        wrappers = result.row_values(row_idx)
        rows.append({key: _unwrap(wrappers[i]) for i, key in enumerate(keys)})
    return rows


def _unwrap(value: Any) -> Any:
    """Strip a ``ValueWrapper`` into a primitive Python value."""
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
