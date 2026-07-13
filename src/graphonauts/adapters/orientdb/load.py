"""OrientDB bulk loader driven directly from Python over the binary protocol.

The previous incarnation of this loader generated 22 OETL pipeline configs
and dispatched each one through ``docker exec /orientdb/bin/oetl.sh``. OETL
parallelism collapsed on hub vertices: the LDBC SNB workload's edge files
write many edges that share a single source or destination (every
``forum_hasMember`` row touches the same Forum, every ``comment_hasTag`` row
touches one of the few thousand Tags), and OETL's per-row parallel workers
thrash on the contended structures. Even with ``parallel: true``,
``tx: false``, ``wal: false``, and ``maxRetries: 100``, edge throughput at
Comment scale was unacceptable.

The replacement removes both the per-row Java overhead and the per-row
index probe that made the OETL ``edge`` transformer expensive. The strategy
has four pillars:

1. *Drive ingest from Python via* ``aioorient`` *over the binary protocol.*
   ``Database.command`` carries one SQL statement per pool-acquired
   connection; ``Database.script`` carries multi-statement batches on a
   separate batch pool. Both routes are one network round trip per call,
   so the loader's choice of chunk size sets the trip count.

2. *Build an in-memory* ``dict[int, RID]`` *per vertex class during vertex
   load.* The server-assigned RID returned by every multi-row
   ``INSERT INTO X (cols) VALUES (...), (...), ...`` is captured into the
   class's RID map. Edges then resolve every FK to a literal
   ``#cluster:position`` without a server-side index probe -- the central
   performance win over OETL.

3. *Use batched scripts for edges.* Each chunk of ``CHUNK_EDGES`` edges
   becomes a ``BEGIN; CREATE EDGE ... FROM #X:Y TO #A:B SET ...; ...;
   COMMIT RETRY 100;`` script. The ``RETRY 100`` clause is the documented
   mitigation for residual page contention on shared hubs in the
   SBTreeBonsai-forced configuration the compose file enables via
   ``-DridBag.embeddedToSbtreeBonsaiThreshold=-1``. With the threshold at
   -1 the vertex record is not rewritten when an edge is added (only the
   external SBTree page), so ``OConcurrentModificationException`` on the
   *vertex's* MVCC version stops happening and the only remaining
   conflict surface is the SBTree page itself -- which ``RETRY 100``
   resolves cheaply on the server side.

4. *Parallelise across both vertex and edge classes.* The
   eight LDBC vertex classes have no within-load dependencies (FK columns
   become edges, deferred to the edge phase), so ``asyncio.gather`` of
   eight class-level tasks lets the default ``aioorient`` pool of eight
   connections stay saturated. The schema's
   ``ALTER CLASS X CLUSTERSELECTION 'round-robin'`` ensures the parallel
   tasks land in different clusters of their respective classes, so the
   parallel writers don't fight over a single cluster's page locks. Edge
   ingest gathers over all edge specs the same way, bounded by the batch
   pool size: because every LDBC canonical name has its own flat edge
   class, two concurrent writers always touch disjoint
   ``out_<edge>`` / ``in_<edge>`` adjacency properties even when their
   endpoints share a hub vertex, and ``COMMIT RETRY 100`` resolves the
   residual SBTree-page contention within a single class cheaply on the
   server side.

The schema, verify queries, the ``OrientDBClient`` wrapper, and the
admin-user seeding helper all remain untouched -- this rewrite changes only
the data-ingest phase.
"""

import asyncio
import csv
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from aioorient.types import RID

from graphonauts.adapters.orientdb import CSV_VARIANT, DATA_RAW_PATH
from graphonauts.adapters.orientdb._shared.csv_specs import (
    JUNCTION_EDGE_SPECS,
    VERTEX_SPECS,
    WITHIN_CSV_EDGE_SPECS,
    EdgeSpec,
    VertexSpec,
    _parse_dt,
)
from graphonauts.adapters.orientdb._shared.schema import (
    CLUSTER_SELECTION,
    DATETIME_FORMAT,
    EDGE_CLASSES,
    EMBEDDED_LIST_PROPERTIES,
    PK_INDEXES,
    RESERVED_CLASSES,
    SECONDARY_INDICES,
    VERTEX_CLASSES,
)
from graphonauts.adapters.orientdb.aioorient.client import OrientDBClient
from graphonauts.utils import printer

CHUNK_VERTICES = 1000
"""Rows per multi-row ``INSERT INTO X (cols) VALUES ...`` statement.

Each row becomes one ``(:p_<i>_<col>, ...)`` placeholder tuple plus one
entry per column in the params dict. At 1000 rows × 10 columns the SQL
text lands around 30-50 KB and the params dict around 10000 entries --
comfortably under any wire limits but enough that the per-round-trip
fixed cost is amortised. Tune in either direction on the first end-to-end
run if the throughput peak sits elsewhere."""

CHUNK_EDGES = 5000
"""Edges per ``BEGIN; CREATE EDGE ...; ...; COMMIT RETRY 100;`` script.

Larger chunks amortise round-trip cost but widen each transaction's page
contention window on hub vertices; smaller chunks mean more round trips
but each one finishes faster. With the flat edge schema each transaction
only touches one edge class's SBTree pages (no cross-canonical sharing),
so the window stays narrow even at 5000 edges per script. If
``COMMIT RETRY`` storms on the hottest hub (e.g. comment_hasTag where
the popular Tags receive ten thousand edges each), drop to 2000."""


def _q(name: str) -> str:
    """Back-quote class names colliding with OrientDB SQL reserved words.

    Currently only ``Comment`` triggers quoting -- ``COMMENT`` is the SQL
    keyword used in ``ALTER PROPERTY ... COMMENT '...'``. Edge classes,
    other vertex classes, and column names are safe to inline as-is.
    """
    return f"`{name}`" if name in RESERVED_CLASSES else name


def _read_chunks(path: Path, keys: list[str], chunk_size: int) -> Iterator[list[dict[str, str]]]:
    """Pipe-delimited CSV -> batches of dicts mapped by positional ``keys``.

    Mirrors :func:`graphonauts.adapters.arangodb.load._read_chunks` so the
    two adapters consume the same CsvCompositeMergeForeign-StringDateFormatter
    archive identically. The on-disk header line is skipped and column
    position is the source of truth -- this avoids ambiguity when a CSV
    repeats a header name (``person_knows_person_0_0.csv`` has ``Person.id``
    as both columns) or uses a dotted variant (``Forum.id`` in
    ``post_0_0.csv``).
    """
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="|")
        next(reader)  # skip header line
        chunk: list[dict[str, str]] = []
        for row in reader:
            chunk.append(dict(zip(keys, row, strict=True)))
            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []
        if chunk:
            yield chunk


def _build_vertex_insert_sql(class_name: str, prop_keys: list[str], n_rows: int) -> str:
    """Render the multi-row ``INSERT INTO X (cols) VALUES ...`` statement.

    Each row's placeholders are namespaced by row index so the params dict
    keys are unique across the whole chunk. The OrientDB SQL parser
    accepts named ``:placeholder`` tokens anywhere a literal would go; the
    binary protocol carries the params as a typed map so list-typed values
    (Person ``email`` and ``language``) round-trip into ``EMBEDDEDLIST
    STRING`` storage without inline JSON-array embedding.
    """
    cols = ", ".join(prop_keys)
    value_tuples = ", ".join("(" + ", ".join(f":p_{i}_{k}" for k in prop_keys) + ")" for i in range(n_rows))
    return f"INSERT INTO {_q(class_name)} ({cols}) VALUES {value_tuples}"


def _build_vertex_params(prop_keys: list[str], chunk: list[dict[str, Any]]) -> dict[str, Any]:
    """Flatten a chunk of property dicts into the params map for the
    multi-row INSERT.

    Key shape ``p_<row_index>_<property_name>`` matches the placeholder
    template emitted by :func:`_build_vertex_insert_sql`. Missing
    properties default to ``None`` (rendered as SQL ``null``) which is
    the right behaviour for LDBC's nullable ``Person.birthday``.
    """
    out: dict[str, Any] = {}
    for i, props in enumerate(chunk):
        for k in prop_keys:
            out[f"p_{i}_{k}"] = props.get(k)
    return out


def _iter_edge_triples(
    spec: EdgeSpec,
    dataset_root: Path,
    rid_maps: dict[str, dict[int, str]],
) -> Iterator[tuple[str, str, dict[str, Any]]]:
    """Yield ``(src_rid_str, dst_rid_str, props_dict)`` for every CSV row.

    The two endpoint ids are coerced to ``int`` (LDBC ids are numeric),
    looked up in the source / destination RID maps the vertex phase built,
    and passed through to the writer as ``#cluster:position`` strings ready
    for direct embedding in the ``CREATE EDGE FROM ... TO ...`` statement.

    For specs flagged ``optional`` the iterator silently skips rows whose
    destination column is the empty string -- LDBC's ``Comment.replyOf``
    split (each comment replies to exactly one of post / comment) and the
    static-CSV self-references (the root continent's empty ``isPartOf``,
    the root TagClass's empty ``isSubclassOf``) all rely on this.
    """
    src_map = rid_maps[spec.src_class]
    dst_map = rid_maps[spec.dst_class]
    src_idx = spec.csv_keys.index(spec.src_id_col)
    dst_idx = spec.csv_keys.index(spec.dst_id_col)
    prop_indices = [(p, spec.csv_keys.index(p.csv_col)) for p in spec.props]

    path = dataset_root / spec.csv_relpath
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="|")
        next(reader)  # skip header line
        for row in reader:
            dst_raw = row[dst_idx]
            if spec.optional and not dst_raw:
                continue
            src_id = int(row[src_idx])
            dst_id = int(dst_raw)
            src_rid = src_map[src_id]
            dst_rid = dst_map[dst_id]
            props: dict[str, Any] = {}
            for prop_col, idx in prop_indices:
                raw = row[idx]
                if prop_col.dtype == "long":
                    props[prop_col.edge_prop] = int(raw)
                elif prop_col.dtype == "datetime":
                    props[prop_col.edge_prop] = _parse_dt(raw)
                else:
                    props[prop_col.edge_prop] = raw
            yield (src_rid, dst_rid, props)


def _build_edge_create_stmt(
    spec: EdgeSpec,
    src_rid: str,
    dst_rid: str,
    props: dict[str, Any],
    prefix: str,
) -> tuple[str, dict[str, Any]]:
    """Render one ``CREATE EDGE`` statement plus its named-param chunk.

    Endpoint RIDs embed inline -- they're server-generated tokens, not
    user data, and the ``#cluster:position`` form is exactly what the SQL
    parser expects after ``FROM`` / ``TO``. Optional edge properties go
    through named parameters so string values (none in LDBC at the moment,
    but future-proofs against quoting hazards) and timestamp longs both
    flow without escaping concerns.
    """
    if not spec.props:
        return f"CREATE EDGE {_q(spec.edge_class)} FROM {src_rid} TO {dst_rid}", {}
    set_parts: list[str] = []
    params: dict[str, Any] = {}
    for prop_col in spec.props:
        param_name = f"{prefix}{prop_col.edge_prop}"
        set_parts.append(f"{prop_col.edge_prop} = :{param_name}")
        params[param_name] = props[prop_col.edge_prop]
    set_clause = " SET " + ", ".join(set_parts)
    stmt = f"CREATE EDGE {_q(spec.edge_class)} FROM {src_rid} TO {dst_rid}{set_clause}"
    return stmt, params


class OrientDBLoader:
    """Drives the four-phase OrientDB bulk load.

    Phases (all run inside a single ``async with self:`` block so the
    framework's ``TimeMonitor`` and ``ServerMemoryMonitor`` see one
    contiguous interval):

    1. **Bootstrap.** The wrapped :class:`OrientDBClient` opens the
       server-level connection, idempotently creates the target database,
       seeds the admin ``OUser`` row via REST, and enters a
       database-scoped session.
    2. **Schema DDL.** One ``ascript`` call declares every vertex / edge
       class, every PK property + ``UNIQUE_HASH_INDEX``, the typed
       multi-valued Person properties (``email`` / ``language`` as
       ``EMBEDDEDLIST STRING``), and switches every vertex class to
       round-robin cluster selection.
    3. **Vertex load.** Eight ``asyncio.gather`` tasks (one per LDBC
       vertex class) stream their CSVs in chunks of :data:`CHUNK_VERTICES`,
       issue multi-row INSERTs, and capture the server-assigned RIDs into
       per-class ``id -> RID`` maps held on the loader.
    4. **Edge load.** All within-CSV and junction edge specs run
       concurrently via ``asyncio.gather``, bounded by the batch pool
       size; rows resolve against the RID maps and ship as
       :data:`CHUNK_EDGES`-sized ``BEGIN ... COMMIT RETRY 100`` scripts on
       the batch pool. The flat one-class-per-canonical edge schema keeps
       concurrent writers on disjoint SBTree pages.
    """

    def __init__(self, client: OrientDBClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"
        # Populated during the vertex phase, consumed during the edge phase.
        # Memory cost at SF1: roughly 200 MB across all eight classes (the
        # Comment map at 2M entries dominates). Freed when the loader is
        # garbage-collected after aload() returns.
        self._rid_maps: dict[str, dict[int, str]] = {}
        # Per-spec wall-clock seconds, surfaced by ``commands/load.py`` into
        # ``LoadResult.per_entity_seconds`` for the saved ``load.json``.
        # Keys are vertex class names (eight entries) and edge canonical
        # names (twenty-three entries). Populated incrementally; on a clean
        # run the dict has thirty-one entries.
        self._per_entity_seconds: dict[str, float] = {}
        # Edge-spec progress counter shared across the gather. asyncio is
        # cooperative so `+= 1` is atomic between awaits -- the increment
        # and the immediately-following task_done call sit in the same
        # non-yielding block, so two specs finishing in the same tick
        # still get distinct N values printed in completion order.
        self._edge_spec_counter: int = 0
        self._edge_spec_total: int = 0

    async def aload(self) -> None:
        async with self:
            self._verify_dataset_present()

            printer.task_start("Bootstrapping database")
            await self._abootstrap()
            printer.task_done("Bootstrapping database")

            printer.task_start("Applying schema (classes + indices + cluster strategy)")
            await self._acreate_schema()
            printer.task_done("Applying schema (classes + indices + cluster strategy)")

            await self._aload_vertices()
            await self._aload_edges_parallel()

    async def aclear(self) -> None:
        """Drop every LDBC class. Edge classes go first so vertex classes
        have no incoming references."""
        statements = [f"DROP CLASS {_q(c)} IF EXISTS UNSAFE" for c in EDGE_CLASSES]
        statements.extend(f"DROP CLASS {_q(c)} IF EXISTS UNSAFE" for c in VERTEX_CLASSES)
        await self.client.ascript(statements)

    async def __aenter__(self) -> "OrientDBLoader":
        self.client.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc_value: Any, tb: Any) -> None:
        await self.client.aclose()

    # ------------------------------------------------------------------

    def _verify_dataset_present(self) -> None:
        if not self.dataset_root.exists():
            raise FileNotFoundError(
                f"Dataset directory not found on host: {self.dataset_root}\n"
                f"Download the SF1 archive ({CSV_VARIANT}) from "
                f"https://ldbcouncil.org/benchmarks/snb/datasets/ and extract "
                f"under data/raw/sf1/."
            )

    async def _abootstrap(self) -> None:
        """Idempotently create the database and seed the admin OUser row.

        Both side effects live inside ``client.aconnect()``: it checks
        whether the target database exists, creates it via the binary
        protocol if not, then seeds the OUser row via REST and opens the
        database session. Repeated invocations are no-ops.
        """
        await self.client.aconnect()

    async def _acreate_schema(self) -> None:
        """Apply class, property, index, and cluster-selection DDL.

        Vertex classes extend ``V``, edge classes extend ``E``. Every
        vertex class gets an ``id LONG`` property with a
        ``UNIQUE_HASH_INDEX``; Person additionally gets typed ``email``
        and ``language`` as ``EMBEDDEDLIST STRING`` so the bulk INSERT
        path never has to rely on type inference at insert time. The
        secondary index block then adds ``NOTUNIQUE`` SB-tree indices
        on the columns that downstream queries probe with range
        predicates (``Person.creationDate`` covers the indexed-range
        workload). Finally every class -- vertex and edge -- is
        switched to round-robin cluster selection so the parallel
        writers (eight vertex tasks plus up to eight concurrent edge
        tasks) spread their inserts across the auto-created clusters
        instead of all queueing on the class's first cluster.

        All statements run as one ``ascript`` call -- OrientDB executes
        them in declared order within the script, so the ``ALTER CLASS
        ... CLUSTERSELECTION`` lines safely follow the ``CREATE CLASS``
        lines that introduced their target classes.

        The database's JSON datetime serialization is pinned first, as a
        standalone ``ALTER DATABASE`` command (see ``schema.DATETIME_FORMAT``):
        OrientDB's default truncates a native ``DATETIME`` to whole seconds over
        the HTTP transport, so the ``aiohttp_rest`` client would otherwise read
        back millisecond-lossy timestamps. The binary drivers ignore the setting,
        so configuring it here at provisioning keeps every read path correct
        without any client mutating database metadata at connect time.
        """
        await self.client.aexecute(f'ALTER DATABASE DATETIMEFORMAT "{DATETIME_FORMAT}"')
        statements: list[str] = []
        statements.extend(f"CREATE CLASS {_q(c)} IF NOT EXISTS EXTENDS V" for c in VERTEX_CLASSES)
        statements.extend(f"CREATE CLASS {_q(c)} IF NOT EXISTS EXTENDS E" for c in EDGE_CLASSES)
        for cls, prop, prop_type in PK_INDEXES:
            statements.append(f"CREATE PROPERTY {_q(cls)}.{prop} IF NOT EXISTS {prop_type}")
            statements.append(f"CREATE INDEX {_q(cls)}.{prop} IF NOT EXISTS UNIQUE_HASH_INDEX")
        for cls, prop, prop_type, idx_type in SECONDARY_INDICES:
            statements.append(f"CREATE PROPERTY {_q(cls)}.{prop} IF NOT EXISTS {prop_type}")
            statements.append(f"CREATE INDEX {_q(cls)}.{prop} IF NOT EXISTS {idx_type}")
        for cls, prop, prop_type in EMBEDDED_LIST_PROPERTIES:
            statements.append(f"CREATE PROPERTY {_q(cls)}.{prop} IF NOT EXISTS {prop_type}")
        statements.extend(f"ALTER CLASS {_q(c)} CLUSTERSELECTION '{CLUSTER_SELECTION}'" for c in VERTEX_CLASSES)
        statements.extend(f"ALTER CLASS {_q(c)} CLUSTERSELECTION '{CLUSTER_SELECTION}'" for c in EDGE_CLASSES)
        await self.client.ascript(statements)

    # ------------------------------------------------------------------
    # Vertex phase
    # ------------------------------------------------------------------

    async def _aload_vertices(self) -> None:
        """Load all eight vertex classes in parallel and capture their RIDs.

        Eight ``asyncio.gather`` tasks share the default eight-connection
        ``aioorient`` query pool. Each task drives one vertex class's CSV
        through chunked multi-row INSERTs and writes its own RID map
        entry into :attr:`_rid_maps` -- the dict access is collision-free
        because each task touches a different class key. After
        ``asyncio.gather`` returns, the edge phase has every RID map it
        needs.
        """
        printer.task_start("Loading vertices (8 classes in parallel)")
        await asyncio.gather(*(self._aload_vertex_class(spec) for spec in VERTEX_SPECS))
        totals = sum(len(m) for m in self._rid_maps.values())
        printer.task_done(
            "Loading vertices (8 classes in parallel)",
            detail=f"{totals:,} vertices across {len(self._rid_maps)} classes",
        )

    async def _aload_vertex_class(self, spec: VertexSpec) -> None:
        """Stream one vertex CSV through chunked multi-row INSERTs.

        Each chunk's INSERT returns one ``OResult`` per inserted record
        with ``OResult.rid`` populated (the result's ``element_type`` is
        ``"vertex"`` for inserts into ``V``-derived classes). Zip with the
        chunk in order to map each input ``id`` to its assigned RID and
        accumulate the class's RID map. Per-class wall-clock is captured
        into ``self._per_entity_seconds`` for the saved ``load.json``.
        """
        path = self.dataset_root / spec.csv_relpath
        rid_map: dict[int, str] = {}
        t0 = time.monotonic()
        for chunk in _read_chunks(path, spec.csv_keys, CHUNK_VERTICES):
            transformed = [spec.transform(row) for row in chunk]
            sql = _build_vertex_insert_sql(spec.class_name, spec.prop_keys, len(transformed))
            params = _build_vertex_params(spec.prop_keys, transformed)
            results = await self.client.aexecute(sql, params=params)
            for props, result in zip(transformed, results, strict=True):
                rid: RID | None = result.rid
                if rid is None:
                    raise RuntimeError(
                        f"INSERT INTO {spec.class_name} returned a row with no @rid -- "
                        f"the server response shape is not what the loader expects."
                    )
                rid_map[int(props["id"])] = str(rid)
        self._rid_maps[spec.class_name] = rid_map
        self._per_entity_seconds[spec.class_name] = round(time.monotonic() - t0, 6)

    # ------------------------------------------------------------------
    # Edge phase
    # ------------------------------------------------------------------

    async def _aload_edges_parallel(self) -> None:
        """Run all 23 edge specs concurrently, bounded by the batch pool.

        Safety relies on three properties of the flat-schema design:

        * Every LDBC canonical name lives on its own OrientDB edge class,
          so two concurrent writers always touch disjoint
          ``out_<edge>`` / ``in_<edge>`` adjacency properties even when
          their endpoints share a vertex.
        * The compose file forces every RidBag into SBTreeBonsai storage
          (``-DridBag.embeddedToSbtreeBonsaiThreshold=-1``), so adding an
          edge does not rewrite the endpoint vertex's record and the
          vertex's MVCC version never bumps because of edge insertion.
        * ``COMMIT RETRY 100`` on each script handles the residual
          SBTree-page contention that survives within a single class.

        With those in place, the concurrency bound is the batch pool size
        (``OrientDBClient`` configures ``batch_pool_size=8``); coroutines
        9-23 simply wait on the pool semaphore. ``asyncio.gather``
        propagates the first exception, so any failure stops the load
        with a clear stack trace.

        Per-spec output is rendered after each spec completes -- the
        prints arrive out of order with respect to the spec declarations,
        but each line carries a ``[i/total]`` counter so the reader can
        see overall phase progress at a glance.
        """
        all_specs = WITHIN_CSV_EDGE_SPECS + JUNCTION_EDGE_SPECS
        self._edge_spec_total = len(all_specs)
        self._edge_spec_counter = 0
        await asyncio.gather(*(self._aload_edge_spec(s) for s in all_specs))
        edge_wall_sum = sum(v for k, v in self._per_entity_seconds.items() if k not in self._rid_maps)
        printer.info(f"All {self._edge_spec_total} edge specs completed (sum of per-spec wall = {edge_wall_sum:.1f}s)")

    async def _aload_edge_spec(self, spec: EdgeSpec) -> None:
        """Stream one edge spec's source CSV in chunks and ship each
        chunk as one ``BEGIN; ...; COMMIT RETRY 100;`` script.

        The triple iterator pre-resolves both endpoint RIDs against the
        in-memory maps, so the wire-level statements carry literal
        ``#cluster:position`` references and the server does no lookups
        per edge. ``COMMIT RETRY 100`` absorbs the residual page
        contention that survives even with the SBTreeBonsai forcing flag.

        On completion, increments the shared progress counter and prints
        a ``[✓] Loading N/total: SPEC (count edges in Ts)`` line via the
        printer's ``task_done`` verb. Per-spec wall-clock is captured
        into ``self._per_entity_seconds`` for the saved ``load.json``.
        """
        t0 = time.monotonic()
        chunk: list[tuple[str, str, dict[str, Any]]] = []
        total = 0
        for triple in _iter_edge_triples(spec, self.dataset_root, self._rid_maps):
            chunk.append(triple)
            if len(chunk) >= CHUNK_EDGES:
                await self._commit_edge_chunk(spec, chunk)
                total += len(chunk)
                chunk = []
        if chunk:
            await self._commit_edge_chunk(spec, chunk)
            total += len(chunk)
        elapsed = round(time.monotonic() - t0, 6)
        self._per_entity_seconds[spec.canonical_name] = elapsed
        self._edge_spec_counter += 1
        printer.task_done(
            f"Loading {self._edge_spec_counter}/{self._edge_spec_total}: {spec.canonical_name}",
            detail=f"{total:,} edges in {elapsed:.2f}s",
        )

    async def _commit_edge_chunk(
        self,
        spec: EdgeSpec,
        chunk: list[tuple[str, str, dict[str, Any]]],
    ) -> None:
        """Build and submit one ``BEGIN; ...; COMMIT RETRY 100;`` script
        carrying every edge in ``chunk``.

        The whole script ships through the wrapped client's ``ascript``
        call, which routes through ``aioorient.Database.script`` on the
        separate batch pool -- short interactive queries on the query
        pool stay unblocked. Param keys are namespaced by the in-chunk
        index so collisions across edges within the same chunk are
        impossible.
        """
        stmts: list[str] = ["BEGIN"]
        params: dict[str, Any] = {}
        for i, (src_rid, dst_rid, props) in enumerate(chunk):
            stmt, p = _build_edge_create_stmt(spec, src_rid, dst_rid, props, prefix=f"e_{i}_")
            stmts.append(stmt)
            params.update(p)
        stmts.append("COMMIT RETRY 100")
        await self.client.ascript(stmts, params=params or None)
