"""``graphonauts capture <db>`` -- persist the actual rows a query returns.

The ``benchmark`` command measures how fast a query answers and throws the rows
away; ``capture`` keeps them. It runs each requested query once against a live,
already-loaded engine and writes the JSON-serialised result set to
``results/capture/<db>/<client>/<query>/<timestamp>/result.json``. ``compare`` then reads
two of these and checks the engines returned the same data -- the correctness
axis the performance benchmark deliberately omits.

Precondition mirrors ``benchmark``: the target container is up and holds the
LDBC SNB SF1 dataset. No warm/cold methodology here -- a single fetch per query
is enough to snapshot the result.

By default every query the adapter implements (intersected with the canonical
catalog) is captured; ``--query`` narrows to one. ``--client`` selects a driver
other than the adapter default.
"""

import asyncio
import errno
import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import typer

from graphonauts.base.compare import to_jsonable
from graphonauts.base.queries import get_all_canonical_ids, get_query
from graphonauts.commands import DB_MODULES, RESULTS_PATH
from graphonauts.commands._common import get_client, get_config, get_queries, load_adapter, timestamp
from graphonauts.runner.execute import afetch_rows, fetch_rows_sync
from graphonauts.utils import printer


def _resolve_query_ids(db_name: str, client_slug: str, query: str | None) -> list[str]:
    """Canonical ids to capture: one (validated) or all implemented-and-catalogued."""
    implemented = get_queries(db_name, client_slug)
    catalog = get_all_canonical_ids()
    if query is not None:
        if query not in implemented:
            available = ", ".join(sorted(implemented))
            raise typer.BadParameter(
                f"Query '{query}' not implemented for {db_name}/{client_slug}. Available: {available}"
            )
        return [query]
    # Catalog order, restricted to what this adapter actually implements.
    return [qid for qid in catalog if qid in implemented]


def _save_capture(
    *,
    db_name: str,
    client_slug: str,
    query_id: str,
    params: dict[str, Any],
    rows: list[dict[str, Any]],
) -> Path:
    """Serialise one result set to ``results/capture/<db>/<client>/<query>/<ts>/result.json``."""
    jsonable = [{k: to_jsonable(v) for k, v in row.items()} for row in rows]
    columns = list(jsonable[0].keys()) if jsonable else []
    directory = RESULTS_PATH / "capture" / db_name / client_slug / query_id / timestamp()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "result.json"
    payload = {
        "database": db_name,
        "client": client_slug,
        "query_id": query_id,
        "params": params,
        "columns": columns,
        "row_count": len(jsonable),
        "timestamp": time.time(),
        "rows": jsonable,
    }
    path.write_text(json.dumps(payload, indent=2))
    return path


@dataclass
class CaptureOutcome:
    """Per-query capture result. ``error`` is set (and ``path`` None) on failure."""

    query_id: str
    row_count: int | None
    path: Path | None
    error: str | None = None


async def _capture_async(
    db_name: str, client: Any, client_slug: str, query_ids: list[str], timeout: float
) -> list[CaptureOutcome]:
    native = get_queries(db_name, client_slug)
    client.connect()
    outcomes: list[CaptureOutcome] = []
    try:
        for qid in query_ids:
            q = get_query(qid)
            try:
                rows = await asyncio.wait_for(afetch_rows(client, native[qid], q.params), timeout)
            except TimeoutError:
                # Too slow to be practical on this engine -- a genuine relational-vs-graph
                # limitation (e.g. recursive shortest-path on Postgres), recorded as such
                # rather than hanging the whole sweep.
                outcomes.append(CaptureOutcome(qid, None, None, f"timeout after {timeout:g}s"))
                continue
            except Exception as exc:
                # One broken query must not abort the sweep -- record and move on.
                outcomes.append(CaptureOutcome(qid, None, None, f"{type(exc).__name__}: {exc}"))
                continue
            path = _save_capture(
                db_name=db_name, client_slug=client_slug, query_id=qid, params=dict(q.params), rows=rows
            )
            outcomes.append(CaptureOutcome(qid, len(rows), path))
    finally:
        await client.aclose()
    return outcomes


def _capture_sync(db_name: str, client: Any, client_slug: str, query_ids: list[str]) -> list[CaptureOutcome]:
    native = get_queries(db_name, client_slug)
    client.connect()
    outcomes: list[CaptureOutcome] = []
    try:
        for qid in query_ids:
            q = get_query(qid)
            try:
                rows = fetch_rows_sync(client, native[qid], q.params)
            except Exception as exc:
                outcomes.append(CaptureOutcome(qid, None, None, f"{type(exc).__name__}: {exc}"))
                continue
            path = _save_capture(
                db_name=db_name, client_slug=client_slug, query_id=qid, params=dict(q.params), rows=rows
            )
            outcomes.append(CaptureOutcome(qid, len(rows), path))
    finally:
        client.close()
    return outcomes


def capture(
    db: str = typer.Argument(..., help=f"Database to capture. One of: {', '.join(DB_MODULES)}"),
    client: str | None = typer.Option(None, "--client", help="Client slug; defaults to the adapter's DEFAULT_CLIENT."),
    query: str | None = typer.Option(None, "--query", help="Single canonical id (e.g. Q-S1); omit to capture all."),
    timeout: float = typer.Option(
        120.0, "--timeout", help="Per-query timeout (s); a query exceeding it is recorded as a limitation. Async only."
    ),
) -> None:
    """Run each query once and persist its result rows under ``results/``."""
    config = get_config(db)
    adapter = load_adapter(db)
    client_slug: str = client or adapter.DEFAULT_CLIENT
    client_obj = get_client(db, client_slug)
    api_style = type(client_obj).api_style
    query_ids = _resolve_query_ids(db, client_slug, query)

    printer.header(f"Capturing {len(query_ids)} query result(s) from {config.name} ({client_slug})")
    printer.blank()

    try:
        if api_style == "async":
            outcomes = asyncio.run(_capture_async(db, client_obj, client_slug, query_ids, timeout))
        else:
            outcomes = _capture_sync(db, client_obj, client_slug, query_ids)
    except OSError as exc:
        if getattr(exc, "errno", None) == errno.ENOSPC:
            printer.error(
                "No space left on device -- free disk space and re-run (large result sets need room under results/capture/)."
            )
            raise typer.Exit(code=1) from exc
        raise

    printer.table(
        headers=["Query", "Rows", "Status"],
        rows=[[o.query_id, "-" if o.row_count is None else f"{o.row_count:,}", o.error or "ok"] for o in outcomes],
        alignments=["<", ">", "<"],
    )
    printer.blank()
    captured = sum(1 for o in outcomes if o.error is None)
    errored = [o.query_id for o in outcomes if o.error is not None]
    printer.info(
        f"Captured {captured}/{len(outcomes)} result set(s) under {RESULTS_PATH / 'capture' / db / client_slug}"
    )
    if errored:
        printer.warning(f"Errored: {', '.join(errored)}")
