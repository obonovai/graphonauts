"""Single-query execution shared by the benchmark runners and ``capture``.

The two ``NativeQuery`` shapes (a native query string vs. an OGM callable) and
the two client surfaces (async vs. sync) give four ways to run one query. That
dispatch is identical whether the caller wants the rows (``capture``, for
cross-DB equivalence) or only the timing (the benchmark runners, which discard
the rows), so it lives here once rather than being re-derived in each caller.

The benchmark runners call these and drop the return value inside their timed
window; ``capture`` keeps it.
"""

from collections.abc import Awaitable
from typing import Any, cast

from graphonauts.base.queries import NativeQuery


async def afetch_rows(
    client: Any,
    native_query: NativeQuery,
    params: dict[str, Any],
) -> list[dict[str, Any]]:
    """Execute one query against an async client and return its rows.

    String queries go through ``client.afetch``; OGM callables are awaited
    with the canonical params spread as keyword arguments (their
    ``QueryCallable`` contract returns ``Awaitable[list[dict]]`` for async
    clients).
    """
    if isinstance(native_query.query, str):
        return cast(list[dict[str, Any]], await client.afetch(native_query.query, params))
    return await cast(Awaitable[list[dict[str, Any]]], native_query.query(client, **params))


def fetch_rows_sync(
    client: Any,
    native_query: NativeQuery,
    params: dict[str, Any],
) -> list[dict[str, Any]]:
    """Execute one query against a sync client and return its rows.

    String queries go through ``client.fetch``; OGM callables are invoked
    directly and return ``list[dict]`` synchronously.
    """
    if isinstance(native_query.query, str):
        return cast(list[dict[str, Any]], client.fetch(native_query.query, params))
    return cast(list[dict[str, Any]], native_query.query(client, **params))
