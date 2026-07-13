"""ArangoDB load: native CLI via ``docker exec arangoimport`` over stdin.

``arangoimport`` is the preferred native ETL for ArangoDB (see
docs/loading/arangodb.md). This adapter invokes it via ``docker exec -i
<container> /usr/bin/arangoimport ...`` and pipes JSONL bytes to its
stdin (``--file -``). Architecture choices:

- **stdin streaming, no JSONL on disk**. ``arangoimport`` reads JSON Lines
  directly from stdin when given ``--file -`` (verified in
  ``docs-hugo/.../arangoimport/examples-json.md`` and the ArangoDB image
  bundles ``arangoimport`` at ``/usr/bin/arangoimport``). We pipe Python's
  per-row JSON output straight in -- no intermediate disk write, no
  ``docker cp`` of large JSONL files, no bind-mount sync issues.

- **Same server endpoint as the previous ``import_bulk`` implementation**.
  ``client-tools/Import/ImportHelper.cpp`` shows ``arangoimport`` POSTs to
  ``/_api/import`` -- byte-for-byte the same endpoint
  ``Collection.import_bulk()`` hits. Server-side ingest performance is
  identical; the only differences are client-side: compiled JSON encoder
  inside arangoimport vs CPython ``json.dumps``, and subprocess startup
  per pipeline vs single async loop. We pre-encode in Python anyway
  (multi-valued ``email`` / ``language`` split, deterministic ``_key``,
  edge ``_from`` / ``_to`` from FK columns) so the encoder advantage is
  largely lost; the fair test is whether subprocess overhead vs Python
  encoding wins out.

- **Edge prefix flags pushed to the CLI**. ``--from-collection-prefix
  Person --to-collection-prefix Tag`` lets edge docs ship bare IDs
  (``"_from": "933"``) -- matches the ``from_prefix`` / ``to_prefix``
  pattern the previous ``import_bulk`` adapter used.

- **Multi-output edges (post -> 3 collections, comment -> 4 collections)**
  spawn N parallel subprocesses; one CSV pass dispatches each row's
  per-output edges to the matching subprocess stdin. Same throughput
  shape as the previous implementation's ``asyncio.gather`` chunk
  shipping.

The schema (vertex/edge collections + secondary indices + named graph) is
created and dropped via the existing ``python-arango-async`` client --
``arangoimport`` is just the bulk-write tool, not the orchestration
layer.
"""

import asyncio
import csv
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from graphonauts.adapters.arangodb import CSV_VARIANT, DATA_RAW_PATH
from graphonauts.adapters.arangodb._shared.schema import (
    EDGE_COLLECTIONS,
    GRAPH_NAME,
    SECONDARY_INDICES,
    VERTEX_COLLECTIONS,
    graph_edge_definitions,
)
from graphonauts.adapters.arangodb.python_arango_async.client import ArangoDBClient
from graphonauts.utils import printer

CHUNK_ROWS = 10_000

# arangoimport runs inside the same container as the ArangoDB server.
ARANGOIMPORT_CONTAINER = "arangodb-graphonaut"
ARANGOIMPORT_BIN = "/usr/bin/arangoimport"

# Server credentials -- match ``ARANGO_ROOT_PASSWORD`` in the compose env.
# arangoimport authenticates as root by default; the named DB is created
# by ``ArangoDBClient.aconnect()`` before any import runs.
_ARANGOIMPORT_BASE_ARGS = (
    "--server.endpoint",
    "tcp://localhost:8529",
    "--server.username",
    "root",
    "--server.password",
    "password",
    "--server.database",
    "graphonauts",
    "--type",
    "jsonl",
    "--file",
    "-",
    "--progress",
    "false",
)


# ---------------------------------------------------------------------------
# CSV reading -- positional keys per file (same approach as Memgraph adapter)
# ---------------------------------------------------------------------------


def _read_chunks(path: Path, keys: list[str], chunk_size: int) -> Iterator[list[dict[str, str]]]:
    """Pipe-delimited CSV -> batches of dicts mapped by positional ``keys``.

    Skips the on-disk header row. Position-based mapping handles the
    ``person_knows_person_0_0.csv`` file's duplicate ``Person.id`` headers
    and the ``Forum.id`` dotted-header column in ``post_0_0.csv`` without
    any per-file special-casing.
    """
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter="|")
        next(reader)  # skip header
        chunk: list[dict[str, str]] = []
        for row in reader:
            chunk.append(dict(zip(keys, row, strict=True)))
            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []
        if chunk:
            yield chunk


def _to_jsonl_line(document: dict[str, Any]) -> bytes:
    """Encode one dict as a single JSONL line (UTF-8, trailing newline)."""
    return (json.dumps(document, ensure_ascii=False) + "\n").encode("utf-8")


def _arangoimport_cmd(
    collection: str,
    *,
    edge: bool = False,
    from_prefix: str | None = None,
    to_prefix: str | None = None,
) -> list[str]:
    """Build the ``docker exec ... arangoimport ...`` argv for one collection."""
    args: list[str] = [
        "docker",
        "exec",
        "-i",
        ARANGOIMPORT_CONTAINER,
        ARANGOIMPORT_BIN,
        "--collection",
        collection,
        *_ARANGOIMPORT_BASE_ARGS,
    ]
    if edge:
        # arangoimport refuses to write edges into a document collection; the
        # collection itself was already created with the edge type by the
        # ``python-arango-async`` schema setup, so we don't pass
        # ``--create-collection``. ``--from-collection-prefix`` strips the
        # vertex collection name from each ``_from`` value on the wire (the
        # CLI prepends it server-side); same for ``--to-collection-prefix``.
        if from_prefix:
            args.extend(["--from-collection-prefix", from_prefix.rstrip("/")])
        if to_prefix:
            args.extend(["--to-collection-prefix", to_prefix.rstrip("/")])
    return args


async def _stream_to_arangoimport(
    cmd: list[str],
    docs: Iterator[dict[str, Any]],
) -> int:
    """Spawn ``cmd``, pipe JSONL docs to its stdin, return doc count.

    Captures stdout / stderr in background tasks so arangoimport can't block
    on a full pipe buffer (its summary output is small but unbounded reads
    are the safe pattern). On non-zero exit the captured stderr is included
    in the raised exception.
    """
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

    stdout_task = asyncio.create_task(proc.stdout.read())
    stderr_task = asyncio.create_task(proc.stderr.read())

    total = 0
    try:
        for doc in docs:
            proc.stdin.write(_to_jsonl_line(doc))
            total += 1
            # Periodic drain so we don't unbounded-buffer in StreamWriter.
            if total % CHUNK_ROWS == 0:
                await proc.stdin.drain()
        await proc.stdin.drain()
    finally:
        proc.stdin.close()

    rc = await proc.wait()
    stdout_bytes = await stdout_task
    stderr_bytes = await stderr_task
    if rc != 0:
        raise RuntimeError(
            f"arangoimport failed (rc={rc}) for {' '.join(cmd[3:])}\n"
            f"stdout: {stdout_bytes.decode(errors='replace')[-2000:]}\n"
            f"stderr: {stderr_bytes.decode(errors='replace')[-2000:]}"
        )
    return total


async def _stream_chunks_to_multiple(
    cmds: list[list[str]],
    transforms: list[Any],  # list[Callable[[dict[str, str]], dict[str, Any] | None]]
    chunk_iter: Iterator[list[dict[str, str]]],
) -> list[int]:
    """Spawn N arangoimport subprocesses; one CSV pass dispatches each row's
    per-output docs to the matching subprocess stdin.

    Memory is bounded to one CSV chunk × N outputs (we never materialise the
    whole dataset). After each chunk we drain every subprocess's stdin in
    parallel so backpressure stays bounded. ``transforms[i]`` returns
    ``None`` for rows that should not produce an edge for output ``i`` (used
    by merged-FK edges with empty FK columns).

    Returns per-output doc counts.
    """
    procs = []
    for cmd in cmds:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
        procs.append(proc)

    drain_tasks = [
        (asyncio.create_task(p.stdout.read()), asyncio.create_task(p.stderr.read()))  # type: ignore[union-attr]
        for p in procs
    ]

    totals = [0] * len(cmds)
    try:
        for chunk in chunk_iter:
            for row in chunk:
                for i, transform in enumerate(transforms):
                    doc = transform(row)
                    if doc is None:
                        continue
                    proc = procs[i]
                    assert proc.stdin is not None
                    proc.stdin.write(_to_jsonl_line(doc))
                    totals[i] += 1
            # Drain after each chunk -- bounded backpressure across N pipes.
            await asyncio.gather(*[p.stdin.drain() for p in procs])  # type: ignore[union-attr]
    finally:
        for p in procs:
            assert p.stdin is not None
            p.stdin.close()

    rcs = await asyncio.gather(*[p.wait() for p in procs])
    stdout_bytes_list = await asyncio.gather(*[t[0] for t in drain_tasks])
    stderr_bytes_list = await asyncio.gather(*[t[1] for t in drain_tasks])

    failures = [(i, rc, stdout_bytes_list[i], stderr_bytes_list[i]) for i, rc in enumerate(rcs) if rc != 0]
    if failures:
        msgs = []
        for i, rc, out, err in failures:
            cmd = cmds[i]
            msgs.append(
                f"arangoimport[{i}] failed (rc={rc}) for {' '.join(cmd[3:])}\n"
                f"stdout: {out.decode(errors='replace')[-1000:]}\n"
                f"stderr: {err.decode(errors='replace')[-1000:]}"
            )
        raise RuntimeError("\n---\n".join(msgs))
    return totals


def _split_or_empty(s: str | None) -> list[str]:
    """Split a semicolon-separated string into a list; empty/None -> []."""
    if not s:
        return []
    return s.split(";")


def _iso_zulu(value: str) -> str:
    """Normalise an LDBC ISO-8601 datetime to ArangoDB's canonical Zulu form.

    The StringDateFormatter archive ships datetimes with an RFC-822-style
    ``+0000`` offset (``2010-02-14T15:32:10.447+0000``). ArangoDB has no native
    date type; its idiom is an ISO-8601 string, and its own ``DATE_ISO8601`` /
    ``DATE_TIMESTAMP`` functions emit and accept the ``...Z`` (Zulu) form --
    crucially, ``DATE_TIMESTAMP`` returns ``null`` for the bare ``+0000`` offset.
    Rewriting the trailing ``+0000`` to ``Z`` yields exactly the string the
    loader used to synthesise from epoch ms, so the stored values -- and every
    query that filters or sorts them -- are unchanged. ``birthday`` needs no
    normalisation: it arrives as a plain calendar date (``1989-12-03``) and is
    stored verbatim.
    """
    return value.replace("+0000", "Z")


# ---------------------------------------------------------------------------
# Per-file column-key sets (positional)
# ---------------------------------------------------------------------------

KEYS_PLACE = ["id", "name", "url", "type", "isPartOf"]
KEYS_TAGCLASS = ["id", "name", "url", "isSubclassOf"]
KEYS_TAG = ["id", "name", "url", "hasType"]
KEYS_ORGANISATION = ["id", "type", "name", "url", "place"]
KEYS_PERSON = [
    "id",
    "firstName",
    "lastName",
    "gender",
    "birthday",
    "creationDate",
    "locationIP",
    "browserUsed",
    "place",
    "language",
    "email",
]
KEYS_FORUM = ["id", "title", "creationDate", "moderator"]
KEYS_POST = [
    "id",
    "imageFile",
    "creationDate",
    "locationIP",
    "browserUsed",
    "language",
    "content",
    "length",
    "creator",
    "forumId",
    "place",
]
KEYS_COMMENT = [
    "id",
    "creationDate",
    "locationIP",
    "browserUsed",
    "content",
    "length",
    "creator",
    "place",
    "replyOfPost",
    "replyOfComment",
]
KEYS_KNOWS = ["start", "end", "creationDate"]
KEYS_HAS_INTEREST = ["person", "tag"]
KEYS_STUDY_AT = ["person", "organisation", "classYear"]
KEYS_WORK_AT = ["person", "organisation", "workFrom"]
KEYS_LIKES_POST = ["person", "post", "creationDate"]
KEYS_LIKES_COMMENT = ["person", "comment", "creationDate"]
KEYS_HAS_MEMBER = ["forum", "person", "joinDate"]
KEYS_FORUM_HAS_TAG = ["forum", "tag"]
KEYS_POST_HAS_TAG = ["post", "tag"]
KEYS_COMMENT_HAS_TAG = ["comment", "tag"]


# ---------------------------------------------------------------------------
# Vertex transforms -- map a raw CSV row dict to an ArangoDB document
# ---------------------------------------------------------------------------


def _doc_place(r: dict[str, str]) -> dict[str, Any]:
    return {
        "_key": r["id"],
        "id": int(r["id"]),
        "name": r["name"],
        "url": r["url"],
        "type": r["type"],
    }


def _doc_tagclass(r: dict[str, str]) -> dict[str, Any]:
    return {"_key": r["id"], "id": int(r["id"]), "name": r["name"], "url": r["url"]}


def _doc_tag(r: dict[str, str]) -> dict[str, Any]:
    return {"_key": r["id"], "id": int(r["id"]), "name": r["name"], "url": r["url"]}


def _doc_organisation(r: dict[str, str]) -> dict[str, Any]:
    return {
        "_key": r["id"],
        "id": int(r["id"]),
        "type": r["type"],
        "name": r["name"],
        "url": r["url"],
    }


def _doc_person(r: dict[str, str]) -> dict[str, Any]:
    return {
        "_key": r["id"],
        "id": int(r["id"]),
        "firstName": r["firstName"],
        "lastName": r["lastName"],
        "gender": r["gender"],
        "birthday": r["birthday"] or None,
        "creationDate": _iso_zulu(r["creationDate"]),
        "locationIP": r["locationIP"],
        "browserUsed": r["browserUsed"],
        "language": _split_or_empty(r.get("language")),
        "email": _split_or_empty(r.get("email")),
    }


def _doc_forum(r: dict[str, str]) -> dict[str, Any]:
    return {
        "_key": r["id"],
        "id": int(r["id"]),
        "title": r["title"],
        "creationDate": _iso_zulu(r["creationDate"]),
    }


def _doc_post(r: dict[str, str]) -> dict[str, Any]:
    return {
        "_key": r["id"],
        "id": int(r["id"]),
        "imageFile": r["imageFile"],
        "creationDate": _iso_zulu(r["creationDate"]),
        "locationIP": r["locationIP"],
        "browserUsed": r["browserUsed"],
        "language": r["language"],
        "content": r["content"],
        "length": int(r["length"]) if r["length"] else 0,
    }


def _doc_comment(r: dict[str, str]) -> dict[str, Any]:
    return {
        "_key": r["id"],
        "id": int(r["id"]),
        "creationDate": _iso_zulu(r["creationDate"]),
        "locationIP": r["locationIP"],
        "browserUsed": r["browserUsed"],
        "content": r["content"],
        "length": int(r["length"]) if r["length"] else 0,
    }


# ---------------------------------------------------------------------------
# Vertex specs: each tells the loader which CSV -> which collection -> how to
# build the document. Order matters only for the named-graph create call;
# vertex inserts themselves are independent (no MATCH lookups).
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VertexSpec:
    csv_relpath: str
    collection: str
    keys: list[str]
    transform: Any  # Callable[[dict[str, str]], dict[str, Any]]
    label: str


VERTEX_STEPS: list[VertexSpec] = [
    VertexSpec("static/place_0_0.csv", "Place", KEYS_PLACE, _doc_place, "Place"),
    VertexSpec("static/tagclass_0_0.csv", "TagClass", KEYS_TAGCLASS, _doc_tagclass, "TagClass"),
    VertexSpec("static/tag_0_0.csv", "Tag", KEYS_TAG, _doc_tag, "Tag"),
    VertexSpec("static/organisation_0_0.csv", "Organisation", KEYS_ORGANISATION, _doc_organisation, "Organisation"),
    VertexSpec(
        "dynamic/person_0_0.csv",
        "Person",
        KEYS_PERSON,
        _doc_person,
        "Person (with merged language/email arrays)",
    ),
    VertexSpec("dynamic/forum_0_0.csv", "Forum", KEYS_FORUM, _doc_forum, "Forum"),
    VertexSpec("dynamic/post_0_0.csv", "Post", KEYS_POST, _doc_post, "Post"),
    VertexSpec("dynamic/comment_0_0.csv", "Comment", KEYS_COMMENT, _doc_comment, "Comment"),
]


# ---------------------------------------------------------------------------
# Edge specs. Two flavours:
# 1. Merged-FK edges: re-read the source vertex CSV, emit edges from FK
#    columns whose value is non-empty.
# 2. Dedicated edge files: one CSV per edge type, ship straight through.
#
# Each spec yields edge documents shaped as ``{"_from": <id>, "_to": <id>,
# ...properties...}`` -- bare IDs only; the importer's ``from_prefix`` /
# ``to_prefix`` adds the vertex collection name on the server side.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EdgeOutput:
    """One destination edge collection within an EdgeSpec.

    A single CSV row may produce edges for multiple collections (e.g.,
    ``post_0_0.csv`` row produces an edge in ``post_has_creator``,
    ``container_of``, *and* ``post_is_located_in``). Bundling those into a
    single ``EdgeSpec.outputs`` list lets the loader read the source CSV
    once and ship per-collection chunks in parallel via ``asyncio.gather``.
    """

    collection: str
    canonical_key: str  # matches EXPECTED_COUNTS_SF1 entry (e.g. "POST_HAS_CREATOR")
    from_prefix: str
    to_prefix: str
    transform: Any  # Callable[[dict[str, str]], dict[str, Any] | None]


@dataclass(frozen=True)
class EdgeSpec:
    """One CSV file -> one or more edge collections.

    Single-output specs (the merged-FK static edges and the dedicated edge
    files) carry exactly one ``EdgeOutput``. Multi-output specs
    (``post_0_0.csv`` and ``comment_0_0.csv``) carry several so a single
    file pass populates all of them; per-collection chunks are shipped
    concurrently per CSV chunk.
    """

    csv_relpath: str
    keys: list[str]
    label: str  # display label for the combined task
    outputs: list[EdgeOutput]


def _edge_place_is_part_of(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["isPartOf"]:
        return None
    return {"_from": r["id"], "_to": r["isPartOf"]}


def _edge_is_subclass_of(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["isSubclassOf"]:
        return None
    return {"_from": r["id"], "_to": r["isSubclassOf"]}


def _edge_has_type(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["hasType"]:
        return None
    return {"_from": r["id"], "_to": r["hasType"]}


def _edge_organisation_is_located_in(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["place"]:
        return None
    return {"_from": r["id"], "_to": r["place"]}


def _edge_person_is_located_in(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["place"]:
        return None
    return {"_from": r["id"], "_to": r["place"]}


def _edge_has_moderator(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["moderator"]:
        return None
    return {"_from": r["id"], "_to": r["moderator"]}


def _edge_post_has_creator(r: dict[str, str]) -> dict[str, Any] | None:
    return {"_from": r["id"], "_to": r["creator"]}


def _edge_container_of(r: dict[str, str]) -> dict[str, Any] | None:
    return {"_from": r["forumId"], "_to": r["id"]}


def _edge_post_is_located_in(r: dict[str, str]) -> dict[str, Any] | None:
    return {"_from": r["id"], "_to": r["place"]}


def _edge_comment_has_creator(r: dict[str, str]) -> dict[str, Any] | None:
    return {"_from": r["id"], "_to": r["creator"]}


def _edge_comment_is_located_in(r: dict[str, str]) -> dict[str, Any] | None:
    return {"_from": r["id"], "_to": r["place"]}


def _edge_reply_of_post(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["replyOfPost"]:
        return None
    return {"_from": r["id"], "_to": r["replyOfPost"]}


def _edge_reply_of_comment(r: dict[str, str]) -> dict[str, Any] | None:
    if not r["replyOfComment"]:
        return None
    return {"_from": r["id"], "_to": r["replyOfComment"]}


def _edge_knows(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["start"], "_to": r["end"], "creationDate": _iso_zulu(r["creationDate"])}


def _edge_likes_post(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["person"], "_to": r["post"], "creationDate": _iso_zulu(r["creationDate"])}


def _edge_likes_comment(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["person"], "_to": r["comment"], "creationDate": _iso_zulu(r["creationDate"])}


def _edge_has_interest(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["person"], "_to": r["tag"]}


def _edge_study_at(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["person"], "_to": r["organisation"], "classYear": int(r["classYear"])}


def _edge_work_at(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["person"], "_to": r["organisation"], "workFrom": int(r["workFrom"])}


def _edge_has_member(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["forum"], "_to": r["person"], "joinDate": _iso_zulu(r["joinDate"])}


def _edge_forum_has_tag(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["forum"], "_to": r["tag"]}


def _edge_post_has_tag(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["post"], "_to": r["tag"]}


def _edge_comment_has_tag(r: dict[str, str]) -> dict[str, Any]:
    return {"_from": r["comment"], "_to": r["tag"]}


def _single(
    csv_relpath: str,
    keys: list[str],
    collection: str,
    canonical_key: str,
    from_prefix: str,
    to_prefix: str,
    transform: Any,
) -> EdgeSpec:
    """Helper for the common single-output edge spec."""
    return EdgeSpec(
        csv_relpath=csv_relpath,
        keys=keys,
        label=canonical_key,
        outputs=[EdgeOutput(collection, canonical_key, from_prefix, to_prefix, transform)],
    )


EDGE_STEPS: list[EdgeSpec] = [
    # --- Merged-FK edges from static vertex files (1 output each) ---
    _single(
        "static/place_0_0.csv",
        KEYS_PLACE,
        "place_is_part_of",
        "PLACE_IS_PART_OF",
        "Place/",
        "Place/",
        _edge_place_is_part_of,
    ),
    _single(
        "static/tagclass_0_0.csv",
        KEYS_TAGCLASS,
        "is_subclass_of",
        "IS_SUBCLASS_OF",
        "TagClass/",
        "TagClass/",
        _edge_is_subclass_of,
    ),
    _single("static/tag_0_0.csv", KEYS_TAG, "has_type", "HAS_TYPE", "Tag/", "TagClass/", _edge_has_type),
    _single(
        "static/organisation_0_0.csv",
        KEYS_ORGANISATION,
        "organisation_is_located_in",
        "ORGANISATION_IS_LOCATED_IN",
        "Organisation/",
        "Place/",
        _edge_organisation_is_located_in,
    ),
    # --- Single-output merged FKs from dynamic vertex files ---
    _single(
        "dynamic/person_0_0.csv",
        KEYS_PERSON,
        "person_is_located_in",
        "PERSON_IS_LOCATED_IN",
        "Person/",
        "Place/",
        _edge_person_is_located_in,
    ),
    _single(
        "dynamic/forum_0_0.csv", KEYS_FORUM, "has_moderator", "HAS_MODERATOR", "Forum/", "Person/", _edge_has_moderator
    ),
    # --- Multi-output: post_0_0.csv read once, three edge collections in parallel ---
    EdgeSpec(
        csv_relpath="dynamic/post_0_0.csv",
        keys=KEYS_POST,
        label="Post edges (3 collections)",
        outputs=[
            EdgeOutput("post_has_creator", "POST_HAS_CREATOR", "Post/", "Person/", _edge_post_has_creator),
            EdgeOutput("container_of", "CONTAINER_OF", "Forum/", "Post/", _edge_container_of),
            EdgeOutput("post_is_located_in", "POST_IS_LOCATED_IN", "Post/", "Place/", _edge_post_is_located_in),
        ],
    ),
    # --- Multi-output: comment_0_0.csv read once, four edge collections in parallel ---
    EdgeSpec(
        csv_relpath="dynamic/comment_0_0.csv",
        keys=KEYS_COMMENT,
        label="Comment edges (4 collections)",
        outputs=[
            EdgeOutput("comment_has_creator", "COMMENT_HAS_CREATOR", "Comment/", "Person/", _edge_comment_has_creator),
            EdgeOutput(
                "comment_is_located_in", "COMMENT_IS_LOCATED_IN", "Comment/", "Place/", _edge_comment_is_located_in
            ),
            EdgeOutput("reply_of_post", "REPLY_OF_POST", "Comment/", "Post/", _edge_reply_of_post),
            EdgeOutput("reply_of_comment", "REPLY_OF_COMMENT", "Comment/", "Comment/", _edge_reply_of_comment),
        ],
    ),
    # --- Dedicated edge files (1 output each) ---
    _single("dynamic/person_knows_person_0_0.csv", KEYS_KNOWS, "knows", "KNOWS", "Person/", "Person/", _edge_knows),
    _single(
        "dynamic/person_likes_post_0_0.csv",
        KEYS_LIKES_POST,
        "likes_post",
        "LIKES_POST",
        "Person/",
        "Post/",
        _edge_likes_post,
    ),
    _single(
        "dynamic/person_likes_comment_0_0.csv",
        KEYS_LIKES_COMMENT,
        "likes_comment",
        "LIKES_COMMENT",
        "Person/",
        "Comment/",
        _edge_likes_comment,
    ),
    _single(
        "dynamic/person_hasInterest_tag_0_0.csv",
        KEYS_HAS_INTEREST,
        "has_interest",
        "HAS_INTEREST",
        "Person/",
        "Tag/",
        _edge_has_interest,
    ),
    _single(
        "dynamic/person_studyAt_organisation_0_0.csv",
        KEYS_STUDY_AT,
        "study_at",
        "STUDY_AT",
        "Person/",
        "Organisation/",
        _edge_study_at,
    ),
    _single(
        "dynamic/person_workAt_organisation_0_0.csv",
        KEYS_WORK_AT,
        "work_at",
        "WORK_AT",
        "Person/",
        "Organisation/",
        _edge_work_at,
    ),
    _single(
        "dynamic/forum_hasMember_person_0_0.csv",
        KEYS_HAS_MEMBER,
        "has_member",
        "HAS_MEMBER",
        "Forum/",
        "Person/",
        _edge_has_member,
    ),
    _single(
        "dynamic/forum_hasTag_tag_0_0.csv",
        KEYS_FORUM_HAS_TAG,
        "forum_has_tag",
        "FORUM_HAS_TAG",
        "Forum/",
        "Tag/",
        _edge_forum_has_tag,
    ),
    _single(
        "dynamic/post_hasTag_tag_0_0.csv",
        KEYS_POST_HAS_TAG,
        "post_has_tag",
        "POST_HAS_TAG",
        "Post/",
        "Tag/",
        _edge_post_has_tag,
    ),
    _single(
        "dynamic/comment_hasTag_tag_0_0.csv",
        KEYS_COMMENT_HAS_TAG,
        "comment_has_tag",
        "COMMENT_HAS_TAG",
        "Comment/",
        "Tag/",
        _edge_comment_has_tag,
    ),
]


class ArangoDBLoader:
    """Loads LDBC SNB SF1 into ArangoDB by streaming JSONL to the ``arangoimport`` CLI over ``docker exec``."""

    def __init__(self, client: ArangoDBClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"

    async def aload(self) -> None:
        async with self:
            self._verify_dataset_present()

            printer.task_start("Clearing database")
            await self._aclear()
            printer.task_done("Clearing database")

            printer.task_start("Creating collections")
            await self._acreate_collections()
            printer.task_done("Creating collections")

            for vspec in VERTEX_STEPS:
                await self._arun_vertex(vspec)

            for espec in EDGE_STEPS:
                await self._arun_edge(espec)

            printer.task_start("Creating secondary indices")
            await self._acreate_indices()
            printer.task_done("Creating secondary indices")

            printer.task_start("Creating named graph")
            await self._acreate_graph()
            printer.task_done("Creating named graph")

    async def aclear(self) -> None:
        await self._aclear()

    async def __aenter__(self) -> "ArangoDBLoader":
        await self.client.aconnect()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback) -> None:  # type: ignore[no-untyped-def]
        await self.client.aclose()

    def _verify_dataset_present(self) -> None:
        if not self.dataset_root.exists():
            raise FileNotFoundError(
                f"Dataset directory not found on host: {self.dataset_root}\n"
                f"Download a SF1 archive from https://ldbcouncil.org/benchmarks/snb/datasets/ "
                f"with variant '{CSV_VARIANT}' and extract under data/raw/sf1/."
            )

    async def _aclear(self) -> None:
        await self.client.adrop_graph(GRAPH_NAME)
        for name in EDGE_COLLECTIONS:
            await self.client.adrop_collection(name)
        for name in VERTEX_COLLECTIONS:
            await self.client.adrop_collection(name)

    async def _acreate_collections(self) -> None:
        for name in VERTEX_COLLECTIONS:
            await self.client.acreate_collection(name, edge=False)
        for name in EDGE_COLLECTIONS:
            await self.client.acreate_collection(name, edge=True)

    async def _acreate_indices(self) -> None:
        for collection, index_type, fields in SECONDARY_INDICES:
            await self.client.aadd_index(collection, index_type, fields)

    async def _acreate_graph(self) -> None:
        await self.client.acreate_graph(GRAPH_NAME, graph_edge_definitions())

    async def _arun_vertex(self, spec: VertexSpec) -> None:
        """Stream one vertex CSV through ``arangoimport`` over stdin."""
        path = self.dataset_root / spec.csv_relpath
        label = f"Loading {spec.label}"
        printer.task_start(label)
        cmd = _arangoimport_cmd(spec.collection, edge=False)

        def _docs() -> Iterator[dict[str, Any]]:
            for chunk in _read_chunks(path, spec.keys, CHUNK_ROWS):
                for row in chunk:
                    yield spec.transform(row)

        total = await _stream_to_arangoimport(cmd, _docs())
        printer.task_done(label, detail=f"{total:,} docs")

    async def _arun_edge(self, spec: EdgeSpec) -> None:
        """Stream one edge CSV through N parallel ``arangoimport`` subprocesses.

        For single-output edge specs (most edges) only one subprocess runs.
        For multi-output specs (post -> 3 collections, comment -> 4 collections)
        N subprocesses run in parallel; one CSV pass dispatches each row's
        per-output edges to the matching subprocess stdin (chunked, so memory
        stays bounded).
        """
        path = self.dataset_root / spec.csv_relpath
        label = f"Loading {spec.label}"
        printer.task_start(label)

        cmds = [
            _arangoimport_cmd(
                o.collection,
                edge=True,
                from_prefix=o.from_prefix,
                to_prefix=o.to_prefix,
            )
            for o in spec.outputs
        ]
        transforms = [o.transform for o in spec.outputs]
        totals = await _stream_chunks_to_multiple(
            cmds,
            transforms,
            _read_chunks(path, spec.keys, CHUNK_ROWS),
        )

        if len(spec.outputs) == 1:
            detail = f"{totals[0]:,} edges"
        else:
            detail = " · ".join(f"{o.canonical_key}: {t:,}" for o, t in zip(spec.outputs, totals, strict=True))
        printer.task_done(label, detail=detail)
