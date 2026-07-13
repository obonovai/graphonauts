"""``graphonauts verify <db>`` -- post-load count checks.

Runs each adapter's ``VERIFY_QUERIES`` and compares actual counts against
``base.ldbc_snb.EXPECTED_COUNTS_SF1``. Entities not present in the expected
counts dict produce a "no expected count configured" status rather than a
failure -- this keeps verify usable on the very first run, when the user has
not yet populated ``EXPECTED_COUNTS_SF1`` with the values pulled from their
SF1 archive.

Output is a single table with columns: entity, expected, actual, status. The
overall ``all_ok`` flag is True iff every entity that *had* an expected count
matched it. Persisted to ``results/verify/<db>/<timestamp>/verify.json``.
"""

import asyncio
import time
from typing import Any

import typer

from graphonauts.base.ldbc_snb import EXPECTED_COUNTS_SF1
from graphonauts.base.results import VerifyEntry, VerifyResult
from graphonauts.base.verify import VerifyQuery
from graphonauts.commands import DB_MODULES, RESULTS_PATH
from graphonauts.commands._common import get_client, get_config, get_verify_queries, timestamp
from graphonauts.utils import printer

# Databases that cannot run the verify sweep. Gremlin holds the entire SF1
# graph in an in-memory TinkerGraph on a 20 GB JVM heap; the 33 count
# traversals push it over that limit and OOM-kill the container. The per-step
# counts printed by ``graphonauts load gremlin`` are the substitute gate.
# See docs/loading/gremlin.md.
_VERIFY_UNSUPPORTED: frozenset[str] = frozenset({"gremlin"})
_VERIFY_DATABASES: tuple[str, ...] = tuple(db for db in DB_MODULES if db not in _VERIFY_UNSUPPORTED)


async def _run_verification(client: Any, queries: list[VerifyQuery]) -> tuple[list[VerifyEntry], bool]:
    entries: list[VerifyEntry] = []
    has_failure = False

    for vq in queries:
        records = await client.afetch(vq.query)
        actual = int(records[0]["count"]) if records else 0
        expected = EXPECTED_COUNTS_SF1.get(vq.entity)
        ok = expected is None or actual == expected
        entries.append(VerifyEntry(entity=vq.entity, expected=expected, actual=actual, ok=ok))
        if expected is not None and not ok:
            has_failure = True

    return entries, not has_failure


def _format_count(n: int | None) -> str:
    return f"{n:,}" if n is not None else "-"


def _status_label(entry: VerifyEntry) -> str:
    if entry.expected is None:
        return "no-expected"
    return "PASS" if entry.ok else "FAIL"


async def _verify(db_name: str) -> None:
    config = get_config(db_name)
    client = get_client(db_name)
    queries = get_verify_queries(db_name)

    client.connect()
    try:
        printer.header(f"Verifying LDBC SNB SF1 in {config.name}")
        printer.blank()
        entries, all_ok = await _run_verification(client, queries)

        printer.table(
            headers=["Entity", "Expected", "Actual", "Status"],
            rows=[[e.entity, _format_count(e.expected), _format_count(e.actual), _status_label(e)] for e in entries],
            alignments=["<", ">", ">", "<"],
        )

        configured = sum(1 for e in entries if e.expected is not None)
        passed = sum(1 for e in entries if e.expected is not None and e.ok)
        printer.blank()
        if configured == 0:
            printer.warning(
                "EXPECTED_COUNTS_SF1 is empty. Paste the actuals into "
                "src/graphonauts/base/ldbc_snb.py to lock the verify gate."
            )
        elif all_ok:
            printer.info(f"Verify result: {passed}/{configured} configured checks passed. ALL OK")
        else:
            printer.error(f"Verify result: {passed}/{configured} configured checks passed. FAILED")

        result_path = RESULTS_PATH / "verify" / config.name / timestamp()
        result = VerifyResult(
            database=config.name,
            timestamp=time.time(),
            entries=entries,
            all_ok=all_ok,
        )
        result.save(result_path)
        printer.key_value("saved", str(result_path))

        if not all_ok:
            raise typer.Exit(code=1)
    finally:
        await client.aclose()


def verify(
    db: str = typer.Argument(..., help=f"Database to verify. One of: {', '.join(_VERIFY_DATABASES)}"),
) -> None:
    """Run post-load count checks against the expected SF1 cardinalities."""
    if db in _VERIFY_UNSUPPORTED:
        raise typer.BadParameter(
            f"verify is not supported for {db}: the in-memory graph OOM-kills the "
            f"container under the count sweep. Rely on the per-step counts printed by "
            f"`graphonauts load {db}` instead."
        )
    asyncio.run(_verify(db))
