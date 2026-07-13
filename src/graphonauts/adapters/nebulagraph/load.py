"""NebulaGraph load: generate importer YAML, run nebula-importer, build indexes.

The flow is structured around what the importer can and cannot do for us:

1. **Pre-flight: cluster readiness.** Compose's depends_on plus per-service
   healthchecks gets us to "graphd0 listens on 9669", but does not by itself
   guarantee that storaged hosts are registered with metad -- that happens
   via the console service's ``ADD HOSTS`` retry loop and may still be in
   flight when the loader connects. The loader polls ``SHOW HOSTS`` until
   every storaged row reports ``ONLINE``; only then is the cluster ready
   to take writes. This poll runs *before* the importer is invoked because
   the importer's ``manager.hooks.before`` block issues ``CREATE SPACE``,
   and CREATE SPACE on a cluster with no online storaged silently produces
   a space with no partition placements -- a state that takes manual
   ``BALANCE LEADER`` calls to recover from.

2. **Importer invocation.** The generated ``config.yaml`` is written to the
   bind-mounted ``docker/nebulagraph-importer/`` directory; ``docker compose
   --profile importer run --rm`` brings up a transient importer container,
   runs it to completion, and tears it down. Stdout is streamed so the
   loader sees progress in real time and can capture per-source timings
   if the importer's log format exposes per-source delimiters. Where it
   does not, total wall-clock is the only honest measurement, and
   ``_per_entity_seconds`` stays empty -- the framework treats missing
   per-entity data as a no-op (the LoadResult default is ``{}``).

3. **Post-load: indexes and statistics.** Indexes are built after data
   ingest (see the index strategy in docs/loading/nebulagraph.md).
   ``CREATE TAG/EDGE INDEX`` in NebulaGraph is
   instantaneous (it just registers in metad), but the backfill happens
   asynchronously via ``REBUILD INDEX``, which returns a job ID. The
   loader submits each REBUILD, then polls ``SHOW JOB <id>`` at ~2 Hz
   until ``FINISHED``. ``SUBMIT JOB STATS`` afterward populates the count
   cache the verify command reads via ``SHOW STATS``.

The wrapped-async style is mandatory here -- ``nebula3-python`` is the only
NebulaGraph client this project uses and ships no native async API. The
NebulaGraphClient bridges via ``asyncio.to_thread``; this module keeps the
orchestration on the main event loop and yields between phases naturally.
"""

import asyncio
from pathlib import Path
from typing import Any

from graphonauts.adapters.nebulagraph import (
    DATASET_HOST_ROOT,
    IMPORTER_CONFIG_HOST_DIR,
    IMPORTER_CONFIG_HOST_PATH,
    STAGED_HOST_ROOT,
)
from graphonauts.adapters.nebulagraph._shared.importer_config import (
    STAGED_TEMPORAL_COLUMNS,
    build_yaml,
)
from graphonauts.adapters.nebulagraph._shared.schema import (
    ALL_INDEX_DDL,
    EDGE_INDEX_DDL,
    TAG_INDEX_DDL,
    rebuild_edge_index_stmt,
    rebuild_tag_index_stmt,
)
from graphonauts.adapters.nebulagraph.nebula3_wrapped_async.client import NebulaGraphClient
from graphonauts.commands import PROJECT_ROOT
from graphonauts.utils import printer

# How long to wait for the storaged tier to register with metad before
# giving up. The console service retries ``ADD HOSTS`` for up to 60 s on
# its own (1 s intervals, 60 attempts) so this generous upper bound covers
# slow first-boot scenarios on cold volumes plus any ``BALANCE LEADER``
# straggle.
SHOW_HOSTS_TIMEOUT_S: float = 180.0
SHOW_HOSTS_POLL_INTERVAL_S: float = 2.0

# Job polling cadence. REBUILD INDEX and SUBMIT JOB STATS both run as
# storage-layer jobs whose progress is visible only through SHOW JOB
# <id>; the poll interval trades off per-call gRPC chatter against
# wall-clock responsiveness on the verify-readiness gate.
JOB_POLL_INTERVAL_S: float = 2.0
JOB_TIMEOUT_S: float = 600.0

# CREATE INDEX -> REBUILD INDEX propagation wait. metad writes the new
# index synchronously; graphd / storaged learn about it only on the next
# heartbeat tick (NebulaGraph ``heartbeat_interval_secs``, default 10 s).
# 20 s mirrors the importer's hooks.before wait between CREATE SPACE and
# the first INSERT and is the same conservative upper bound.
INDEX_PROPAGATION_WAIT_S: float = 20.0

# Some sources expect their entity to exist in the schema before the
# importer kicks off, but the importer's ``manager.hooks.before`` already
# handles that internally. This constant is here for the loader to bail
# early if the user has not extracted the SF1 archive yet.
COMPOSE_FILE_RELPATH: str = "docker/nebulagraph.compose.yml"
IMPORTER_SERVICE_NAME: str = "nebula-importer"
IMPORTER_PROFILE: str = "importer"


class NebulaGraphLoader:
    """Loads LDBC SNB SF1 into NebulaGraph via nebula-importer + post-load DDL."""

    def __init__(self, client: NebulaGraphClient) -> None:
        self.client = client
        self.compose_path: Path = PROJECT_ROOT / COMPOSE_FILE_RELPATH
        # Per-entity timing dict. Populated from the importer's log output
        # where the format allows; otherwise stays empty and the LoadResult
        # carries only the aggregate ``total_time_s``.
        self._per_entity_seconds: dict[str, float] = {}

    # ------------------------------------------------------------------
    # Entry point
    # ------------------------------------------------------------------

    async def aload(self) -> None:
        self._verify_dataset_present()

        printer.task_start("Waiting for storaged hosts to be ONLINE")
        # Pre-importer phase: space does not exist yet, so do not USE it.
        self.client.set_use_space(False)
        await self._wait_for_storaged_online()
        printer.task_done("Waiting for storaged hosts to be ONLINE")

        printer.task_start("Staging offset-stripped temporal CSVs")
        self._stage_temporal_csvs()
        printer.task_done("Staging offset-stripped temporal CSVs")

        printer.task_start("Writing nebula-importer config.yaml")
        self._write_importer_config()
        printer.task_done("Writing nebula-importer config.yaml")

        printer.task_start("Running nebula-importer (creates schema + ingests data)")
        await self._run_importer()
        printer.task_done("Running nebula-importer (creates schema + ingests data)")

        # Importer's hooks.before created the space, ran the schema DDL,
        # and waited for heartbeat propagation; the space is now ready to
        # USE on every session.
        self.client.set_use_space(True)

        if ALL_INDEX_DDL:
            printer.task_start("Creating indexes + REBUILD INDEX")
            await self._create_and_rebuild_indexes()
            printer.task_done("Creating indexes + REBUILD INDEX")

        printer.task_start("SUBMIT JOB STATS")
        await self._submit_job_stats()
        printer.task_done("SUBMIT JOB STATS")

    # ------------------------------------------------------------------
    # Pre-flight
    # ------------------------------------------------------------------

    def _verify_dataset_present(self) -> None:
        if not DATASET_HOST_ROOT.exists():
            raise FileNotFoundError(
                f"Dataset directory not found on host: {DATASET_HOST_ROOT}\n"
                "Download a SF1 archive from https://ldbcouncil.org/benchmarks/snb/datasets/ "
                "with variant 'CsvCompositeMergeForeign-StringDateFormatter' and extract under data/raw/sf1/."
            )

    async def _wait_for_storaged_online(self) -> None:
        """Poll ``SHOW HOSTS`` until every storaged row is ``Status: ONLINE``.

        The console service runs ``ADD HOSTS`` in a 60-attempt retry loop;
        until at least one attempt succeeds, ``SHOW HOSTS`` returns rows
        with ``Status: OFFLINE`` and the cluster will accept neither
        space creation nor data writes. SF1 hosts come up within a couple
        of seconds on warm volumes, single-digit-minute on cold ones; the
        :data:`SHOW_HOSTS_TIMEOUT_S` budget covers both.
        """
        deadline = asyncio.get_event_loop().time() + SHOW_HOSTS_TIMEOUT_S
        while True:
            try:
                rows = await self.client.afetch("SHOW HOSTS")
            except Exception as exc:  # noqa: BLE001 -- early-boot retry path
                printer.info(f"  SHOW HOSTS not yet reachable ({exc!s}); retrying...")
                rows = []
            online = [r for r in rows if r.get("Status") == "ONLINE"]
            offline_or_missing = [r for r in rows if r.get("Status") != "ONLINE"]
            if rows and not offline_or_missing:
                return
            if asyncio.get_event_loop().time() >= deadline:
                raise TimeoutError(
                    f"Storaged hosts did not all reach ONLINE within {SHOW_HOSTS_TIMEOUT_S}s. Last SHOW HOSTS: {rows!r}"
                )
            printer.info(
                f"  storaged online: {len(online)}/{len(rows) or '?'} -- "
                f"waiting {SHOW_HOSTS_POLL_INTERVAL_S}s and retrying"
            )
            await asyncio.sleep(SHOW_HOSTS_POLL_INTERVAL_S)

    # ------------------------------------------------------------------
    # Importer
    # ------------------------------------------------------------------

    def _stage_temporal_csvs(self) -> None:
        """Write offset-stripped copies of the temporal-bearing CSVs.

        NebulaGraph's ``DATETIME`` is timezone-naive and rejects the archive's
        ``+0000`` offset (verified: ``datetime("...+0000")`` -> ``BAD_DATA``),
        and ``nebula-importer`` cannot transform a value on the way in. So each
        file listed in :data:`STAGED_TEMPORAL_COLUMNS` is copied here with the
        trailing ``+0000`` removed from just its datetime column(s) --
        ``2010-02-14T15:32:10.447+0000`` -> ``2010-02-14T15:32:10.447``, which
        NebulaGraph parses as a UTC datetime (the containers run ``TZ=UTC``).

        The transform is a line-oriented ``split("|")`` / ``join("|")`` rather
        than a ``csv`` round-trip: LDBC CSVs are unquoted pipe-delimited, and
        touching only the datetime column index leaves every other byte -- and
        any incidental ``+0000`` inside free-text ``content`` -- untouched.
        ``birthday`` carries no offset and is copied verbatim.
        """
        for relpath, dt_cols in STAGED_TEMPORAL_COLUMNS.items():
            src = DATASET_HOST_ROOT / relpath
            dst = STAGED_HOST_ROOT / relpath
            dst.parent.mkdir(parents=True, exist_ok=True)
            with (
                open(src, encoding="utf-8", newline="") as fin,
                open(dst, "w", encoding="utf-8", newline="") as fout,
            ):
                header = fin.readline()
                fout.write(header)  # column names carry no offset
                for line in fin:
                    newline_suffix = line[len(line.rstrip("\n")) :]
                    parts = line.rstrip("\n").split("|")
                    for i in dt_cols:
                        parts[i] = parts[i].replace("+0000", "")
                    fout.write("|".join(parts) + newline_suffix)

    def _write_importer_config(self) -> None:
        IMPORTER_CONFIG_HOST_DIR.mkdir(parents=True, exist_ok=True)
        IMPORTER_CONFIG_HOST_PATH.write_text(build_yaml(), encoding="utf-8")

    async def _run_importer(self) -> None:
        """Run the importer via ``docker compose --profile importer run --rm``.

        ``run --rm`` brings up only the importer service (plus its
        ``depends_on`` chain), runs the configured command, removes the
        container on exit. The importer's stdout / stderr stream onto the
        host where this process prints them via :func:`printer.info`; any
        non-zero exit raises and the load aborts.
        """
        cmd = [
            "docker",
            "compose",
            "-f",
            str(self.compose_path),
            "--profile",
            IMPORTER_PROFILE,
            "run",
            "--rm",
            IMPORTER_SERVICE_NAME,
        ]
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        assert proc.stdout is not None
        async for raw in proc.stdout:
            line = raw.decode(errors="replace").rstrip()
            if line:
                printer.info(f"  importer | {line}")
        returncode = await proc.wait()
        if returncode != 0:
            raise RuntimeError(f"nebula-importer exited with code {returncode}; see streamed logs above")

    # ------------------------------------------------------------------
    # Indexes
    # ------------------------------------------------------------------

    async def _create_and_rebuild_indexes(self) -> None:
        """Apply every CREATE TAG / EDGE INDEX, then REBUILD each, poll to FINISHED.

        ``CREATE INDEX`` is metad-local and returns instantly. ``REBUILD
        INDEX`` is the storaged-level data-fill step and returns a job ID
        that ``SHOW JOB <id>`` reports against. Running the rebuilds
        sequentially keeps the storaged tier from thrashing -- they all
        scan the same RocksDB column families -- and serialising them on
        SF1 costs only seconds-not-minutes.

        Heartbeat-propagation wait between CREATE and REBUILD: the same
        gotcha that needs a ``manager.hooks.before.wait: 20s`` after CREATE
        SPACE applies to CREATE INDEX. The metad write is immediate but
        graphd / storaged caches refresh only on the next heartbeat tick
        (~10 s by default); without the wait, REBUILD INDEX fires against a
        graphd whose schema cache does not yet contain the index and the
        query fails with ``SemanticError: Index <name> not found in space``.
        """
        for name, ddl in ALL_INDEX_DDL.items():
            printer.info(f"  CREATE INDEX {name}")
            await self.client.aexecute(ddl)

        printer.info(f"  waiting {INDEX_PROPAGATION_WAIT_S}s for index schema propagation")
        await asyncio.sleep(INDEX_PROPAGATION_WAIT_S)

        for name in TAG_INDEX_DDL:
            await self._submit_and_poll_job(rebuild_tag_index_stmt(name), label=f"REBUILD TAG INDEX {name}")
        for name in EDGE_INDEX_DDL:
            await self._submit_and_poll_job(rebuild_edge_index_stmt(name), label=f"REBUILD EDGE INDEX {name}")

        # The freshly-built indexes change query plans; the stats cache
        # (if any) is no longer authoritative.
        self.client.invalidate_stats_cache()

    # ------------------------------------------------------------------
    # Statistics
    # ------------------------------------------------------------------

    async def _submit_job_stats(self) -> None:
        """Run ``SUBMIT JOB STATS`` and wait for the underlying job to FINISH.

        ``SUBMIT JOB STATS`` updates the per-tag / per-edge count cache
        that ``SHOW STATS`` reads back; without it, ``SHOW STATS`` returns
        stale (or empty) numbers. Polling cadence matches index rebuilds
        -- the underlying storage scan is the same machinery.
        """
        await self._submit_and_poll_job("SUBMIT JOB STATS", label="SUBMIT JOB STATS")
        self.client.invalidate_stats_cache()

    async def _submit_and_poll_job(self, submit_stmt: str, *, label: str) -> None:
        """Submit a job-shaped nGQL statement, poll its ID to FINISHED.

        nGQL job statements (``SUBMIT JOB STATS``, ``REBUILD TAG INDEX
        <name>``, etc.) return a single-row result whose first column is
        the new job ID. The caller can monitor that ID with ``SHOW JOB
        <id>``.

        ``SHOW JOB <id>`` returns a three-section result set (per the
        nGQL reference, ``3.ngql-guide/4.job-statements.md``):

        - **Row 0**: the job-level summary -- ``Job Id``, ``Command``,
          and the aggregate ``Status`` (one of ``QUEUE`` /
          ``RUNNING`` / ``FINISHED`` / ``FAILED`` / ``STOPPED``).
        - **Rows 1..N**: per-task rows on each storaged process the job
          dispatched to, each with its own ``Status``.
        - **Last row**: a tally line where the column normally holding
          ``Status`` reads ``"Failed:0"`` (counter, not status). Reading
          this row as if it were a real status row drops the poll into
          a busy-wait that never converges.

        We treat the job's overall state as row 0's ``Status``: if it
        reads ``FINISHED``, the job is done; ``FAILED`` / ``STOPPED``
        raises; anything else means keep polling.
        """
        submit_rows = await self.client.afetch(submit_stmt)
        job_id = _extract_job_id(submit_rows)
        printer.info(f"  {label} -> job {job_id}")

        deadline = asyncio.get_event_loop().time() + JOB_TIMEOUT_S
        while True:
            rows = await self.client.afetch(f"SHOW JOB {job_id}")
            if rows:
                job_status = str(rows[0].get("Status", ""))
                if job_status == "FINISHED":
                    return
                if job_status in ("FAILED", "STOPPED"):
                    raise RuntimeError(f"{label}: job {job_id} reported status {job_status}; full rows: {rows!r}")
            if asyncio.get_event_loop().time() >= deadline:
                raise TimeoutError(f"{label}: job {job_id} did not finish within {JOB_TIMEOUT_S}s")
            await asyncio.sleep(JOB_POLL_INTERVAL_S)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _extract_job_id(rows: list[dict[str, Any]]) -> int:
    """Pull the integer Job ID out of a SUBMIT JOB result.

    nGQL job-submit statements consistently project a single column named
    ``New Job Id`` (or, in some 3.x patches, ``New Job ID``). We accept
    either spelling and fall back to the first integer value in the row
    so a future column-name tweak doesn't quietly break the loader.
    """
    if not rows:
        raise RuntimeError("SUBMIT JOB returned no rows")
    row = rows[0]
    for key in ("New Job Id", "New Job ID", "Job Id", "JobId"):
        value = row.get(key)
        if isinstance(value, int):
            return value
    for value in row.values():
        if isinstance(value, int):
            return value
    raise RuntimeError(f"Could not extract job ID from row: {row!r}")
