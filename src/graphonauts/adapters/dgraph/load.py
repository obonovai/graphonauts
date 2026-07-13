"""Dgraph load: stream LDBC CSVs -> gzipped RDF N-Quads -> ``dgraph bulk``.

``dgraph bulk`` is the native ETL for Dgraph (see docs/loading/dgraph.md,
"Why dgraph bulk"). Bulk is the offline, fastest path: it requires alpha to
NOT be running while it generates the posting-list directory, then alpha
boots against that directory ready to serve. Architecture:

- **Single gzipped RDF file**. Bulk's ``-f`` accepts a comma-separated
  list, but per the source (``cmd/bulk/loader.go``) the reader processes
  files sequentially -- multiple files give us nothing over one big
  ``snb.rdf.gz``. We stream every CSV through the transform and write
  one N-Quad per line, gzipped, with no on-Python-side accumulation
  beyond a single dict for the active CSV row.

- **No stdin support**. Bulk requires the file on disk inside its
  container. We write to a host staging directory and ``docker cp`` it
  into ``zero`` -- the same pattern as the Memgraph and OrientDB
  adapters, which also avoids the Docker Desktop macOS bind-mount sync
  issue (post-startup host writes are silently dropped through
  grpcfuse).

- **Two-phase container lifecycle**. ``docker compose up -d`` starts
  ``zero`` only (alpha is profile-gated). The loader runs bulk in zero,
  then brings alpha up via ``docker compose --profile runtime up -d``
  and waits for its gRPC listener log line before returning. The
  framework's ``MultiServerMemoryMonitor`` aggregates memory across
  both: alpha contributes 0 until it boots (NotFound -> 0), then its
  full footprint after, so the load delta correctly captures alpha's
  startup cost.

- **Single bulk shard**. ``--map_shards 1 --reduce_shards 1`` produces
  one ``0/p`` directory; alpha's compose command points ``-p`` at that
  exact path. Multi-shard bulks are for distributed alpha clusters.

- **Schema submitted via ``-s schema.txt``**. Bulk applies the schema
  before ingest; no separate alter call is needed. The schema lives in
  ``_shared/schema.py`` as a Python string and is written to staging
  alongside the RDF.

Indices are baked into the schema and applied during bulk -- no per-query
setup/teardown. See docs/loading/dgraph.md (Index strategy).
"""

import asyncio
import csv
import gzip
import shutil
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from graphonauts.adapters.dgraph import (
    ALPHA_CONTAINER,
    ALPHA_HEALTH_INDICATORS,
    CSV_VARIANT,
    DATA_RAW_PATH,
    ZERO_CONTAINER,
)
from graphonauts.adapters.dgraph._shared.schema import DQL_SCHEMA
from graphonauts.adapters.dgraph.pydgraph_async.client import DgraphClient
from graphonauts.base.temporal import normalise_rfc3339_offset
from graphonauts.commands import PROJECT_ROOT
from graphonauts.utils import ContainerManager, printer

CHUNK_ROWS = 50_000

# Inside-container paths.
CONTAINER_STAGING = "/dgraph/staging"
CONTAINER_RDF_PATH = f"{CONTAINER_STAGING}/snb.rdf.gz"
CONTAINER_SCHEMA_PATH = f"{CONTAINER_STAGING}/schema.txt"
CONTAINER_BULK_OUT = "/dgraph/bulk-out"

# Host staging dir (created on demand, cleaned up between runs).
HOST_STAGING = PROJECT_ROOT / "data" / "dgraph-staging"


# ---------------------------------------------------------------------------
# CSV reading -- positional column keys per file.
# ---------------------------------------------------------------------------


def _read_chunks(path: Path, keys: list[str], chunk_size: int) -> Iterator[list[dict[str, str]]]:
    """Pipe-delimited CSV -> batches of dicts mapped by positional ``keys``.

    Skips the on-disk header row. Position-based mapping handles the
    ``person_knows_person_0_0.csv`` file's duplicate ``Person.id`` headers
    and the dotted-header columns in junction files
    (``person_email_emailaddress_0_0.csv``'s ``Person.id``) without any
    per-file special-casing.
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


# ---------------------------------------------------------------------------
# N-Quads emission helpers. Each ``_*_triple`` returns a single line WITHOUT
# the trailing newline; the writer adds it. Empty values yield nothing
# (so callers can safely call regardless of whether an FK is present).
# ---------------------------------------------------------------------------


def _blank(label: str, ldbc_id: str) -> str:
    """Build a typed blank-node identifier: ``_:<Label>_<id>``.

    Different LDBC types may share integer IDs (Place 1353, Person 1353
    are different entities), so the label prefix is required for
    correctness. Dgraph's bulk loader assigns one UID per unique blank
    node identifier, so consistent prefixing is what binds the edge
    triples to the right vertices.
    """
    return f"_:{label}_{ldbc_id}"


def _escape_str(value: str) -> str:
    """Minimal N-Quads string escape: backslash, quote, newline, tab."""
    return (
        value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )


def _str_triple(subj: str, pred: str, value: str | None) -> str | None:
    if value is None or value == "":
        return None
    return f'{subj} <{pred}> "{_escape_str(value)}" .'


def _int_triple(subj: str, pred: str, value: str | None) -> str | None:
    if value is None or value == "":
        return None
    return f'{subj} <{pred}> "{value}"^^<xs:int> .'


def _datetime_triple(subj: str, pred: str, value: str | None) -> str | None:
    if value is None or value == "":
        return None
    return f'{subj} <{pred}> "{normalise_rfc3339_offset(value)}"^^<xs:dateTime> .'


def _facet_datetime(key: str, value: str | None) -> str:
    """Build a ``key=<RFC3339>`` facet clause for a datetime edge property.

    Facet values are emitted **unquoted** so Dgraph's facet parser
    auto-detects the type: ``types/facets/utils.go::valAndValType`` sends a
    non-quoted token through ``types.ParseTime`` and stores a ``DATETIME``
    facet. A quoted value (``"2010-…"``) is taken as a literal STRING facet
    instead, losing the temporal type. The RFC-3339 offset is normalised
    (``+0000`` -> ``+00:00``) exactly as the node ``datetime`` predicates are,
    which is the form ``ParseTime``'s RFC3339 branch accepts (millisecond
    fraction and ``+00:00`` offset included). Empty -> no facet.
    """
    return f"{key}={normalise_rfc3339_offset(value)}" if value else ""


def _facet_int(key: str, value: str | None) -> str:
    """Build a ``key=<int>`` facet clause for an integer edge property.

    Also unquoted: ``valAndValType`` tries ``strconv.ParseInt`` first, so a
    bare ``2011`` becomes an ``INT`` facet. A quoted ``"2011"`` would instead
    match a ``YYYY`` time format and be mis-stored as a datetime, so the value
    must stay bare. Empty -> no facet.
    """
    return f"{key}={value}" if value else ""


def _uid_triple(subj: str, pred: str, target: str, facets: str = "") -> str:
    """One uid-edge N-Quad, optionally carrying facets (edge properties).

    ``facets`` is a pre-built, comma-separated facet clause (e.g.
    ``"creationDate=2010-…+00:00"``); empty means a plain edge. Facets are
    schemaless in Dgraph -- they need no ``schema.txt`` declaration -- and the
    RDF facet clause sits between the object and the terminating ``.``.
    """
    clause = f" ({facets})" if facets else ""
    return f"{subj} <{pred}> {target}{clause} ."


def _type_triple(subj: str, label: str) -> str:
    return f'{subj} <dgraph.type> "{label}" .'


# ---------------------------------------------------------------------------
# Per-file column-key sets (positional). Same shape as the ArangoDB and
# Memgraph adapters; the StringDateFormatter MergeForeign archive carries
# Person's email/language in junction files rather than merged columns,
# so KEYS_PERSON has no email/language entries.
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
KEYS_PERSON_EMAIL = ["person", "email"]
KEYS_PERSON_SPEAKS = ["person", "language"]


# ---------------------------------------------------------------------------
# Vertex emitters: yield one or more N-Quad strings per row. Each emitter
# also yields the per-row ``_uid_triple`` calls for any FK columns the row
# carries (Person.place -> person_is_located_in, Post.creator/forumId/place
# -> 3 edge triples on the same row, etc.) -- one CSV pass produces both
# the vertex and its outgoing edges.
# ---------------------------------------------------------------------------


def _emit_place(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Place", r["id"])
    yield _type_triple(s, "Place")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "name", r.get("name")):
        yield t
    if t := _str_triple(s, "url", r.get("url")):
        yield t
    if t := _str_triple(s, "type_label", r.get("type")):
        yield t
    if r.get("isPartOf"):
        yield _uid_triple(s, "place_is_part_of", _blank("Place", r["isPartOf"]))


def _emit_tagclass(r: dict[str, str]) -> Iterator[str]:
    s = _blank("TagClass", r["id"])
    yield _type_triple(s, "TagClass")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "name", r.get("name")):
        yield t
    if t := _str_triple(s, "url", r.get("url")):
        yield t
    if r.get("isSubclassOf"):
        yield _uid_triple(s, "is_subclass_of", _blank("TagClass", r["isSubclassOf"]))


def _emit_tag(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Tag", r["id"])
    yield _type_triple(s, "Tag")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "name", r.get("name")):
        yield t
    if t := _str_triple(s, "url", r.get("url")):
        yield t
    if r.get("hasType"):
        yield _uid_triple(s, "has_type", _blank("TagClass", r["hasType"]))


def _emit_organisation(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Organisation", r["id"])
    yield _type_triple(s, "Organisation")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "name", r.get("name")):
        yield t
    if t := _str_triple(s, "url", r.get("url")):
        yield t
    if t := _str_triple(s, "type_label", r.get("type")):
        yield t
    if r.get("place"):
        yield _uid_triple(s, "organisation_is_located_in", _blank("Place", r["place"]))


def _emit_person(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Person", r["id"])
    yield _type_triple(s, "Person")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "firstName", r.get("firstName")):
        yield t
    if t := _str_triple(s, "lastName", r.get("lastName")):
        yield t
    if t := _str_triple(s, "gender", r.get("gender")):
        yield t
    if t := _datetime_triple(s, "birthday", r.get("birthday")):
        yield t
    if t := _datetime_triple(s, "creationDate", r.get("creationDate")):
        yield t
    if t := _str_triple(s, "locationIP", r.get("locationIP")):
        yield t
    if t := _str_triple(s, "browserUsed", r.get("browserUsed")):
        yield t
    if r.get("place"):
        yield _uid_triple(s, "person_is_located_in", _blank("Place", r["place"]))


def _emit_forum(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Forum", r["id"])
    yield _type_triple(s, "Forum")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "title", r.get("title")):
        yield t
    if t := _datetime_triple(s, "creationDate", r.get("creationDate")):
        yield t
    if r.get("moderator"):
        yield _uid_triple(s, "has_moderator", _blank("Person", r["moderator"]))


def _emit_post(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Post", r["id"])
    yield _type_triple(s, "Post")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _str_triple(s, "imageFile", r.get("imageFile")):
        yield t
    if t := _datetime_triple(s, "creationDate", r.get("creationDate")):
        yield t
    if t := _str_triple(s, "locationIP", r.get("locationIP")):
        yield t
    if t := _str_triple(s, "browserUsed", r.get("browserUsed")):
        yield t
    if t := _str_triple(s, "post_language", r.get("language")):
        yield t
    if t := _str_triple(s, "content", r.get("content")):
        yield t
    if t := _int_triple(s, "length", r.get("length")):
        yield t
    if r.get("creator"):
        yield _uid_triple(s, "post_has_creator", _blank("Person", r["creator"]))
    if r.get("forumId"):
        # CONTAINER_OF is Forum -> Post; emit the triple on the Forum side
        # so its uid-list grows with this post.
        yield _uid_triple(_blank("Forum", r["forumId"]), "container_of", s)
    if r.get("place"):
        yield _uid_triple(s, "post_is_located_in", _blank("Place", r["place"]))


def _emit_comment(r: dict[str, str]) -> Iterator[str]:
    s = _blank("Comment", r["id"])
    yield _type_triple(s, "Comment")
    yield f'{s} <ldbc_id> "{r["id"]}"^^<xs:int> .'
    if t := _datetime_triple(s, "creationDate", r.get("creationDate")):
        yield t
    if t := _str_triple(s, "locationIP", r.get("locationIP")):
        yield t
    if t := _str_triple(s, "browserUsed", r.get("browserUsed")):
        yield t
    if t := _str_triple(s, "content", r.get("content")):
        yield t
    if t := _int_triple(s, "length", r.get("length")):
        yield t
    if r.get("creator"):
        yield _uid_triple(s, "comment_has_creator", _blank("Person", r["creator"]))
    if r.get("place"):
        yield _uid_triple(s, "comment_is_located_in", _blank("Place", r["place"]))
    if r.get("replyOfPost"):
        yield _uid_triple(s, "reply_of_post", _blank("Post", r["replyOfPost"]))
    if r.get("replyOfComment"):
        yield _uid_triple(s, "reply_of_comment", _blank("Comment", r["replyOfComment"]))


# ---------------------------------------------------------------------------
# Junction-file emitters: each row produces exactly one triple on the
# matching Person blank node. Multi-valued strings (email, speaks) are
# encoded as repeated identical-predicate triples per Dgraph's [string]
# semantics.
# ---------------------------------------------------------------------------


def _emit_person_email(r: dict[str, str]) -> Iterator[str]:
    if r.get("email"):
        yield f'{_blank("Person", r["person"])} <email> "{_escape_str(r["email"])}" .'


def _emit_person_speaks(r: dict[str, str]) -> Iterator[str]:
    if r.get("language"):
        yield f'{_blank("Person", r["person"])} <speaks> "{_escape_str(r["language"])}" .'


# ---------------------------------------------------------------------------
# Dedicated edge-file emitters: one edge triple per row. Edges that carry an
# LDBC scalar property attach it as a Dgraph facet (see ``_facet_*``): the
# temporal edges (``creationDate`` on KNOWS / LIKES_*, ``joinDate`` on
# HAS_MEMBER) and the integer-year edges (``classYear`` on STUDY_AT,
# ``workFrom`` on WORK_AT). Facets are schemaless, so DQL_SCHEMA is unchanged.
# ---------------------------------------------------------------------------


def _emit_knows(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(
        _blank("Person", r["start"]),
        "knows",
        _blank("Person", r["end"]),
        _facet_datetime("creationDate", r.get("creationDate")),
    )


def _emit_likes_post(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(
        _blank("Person", r["person"]),
        "likes_post",
        _blank("Post", r["post"]),
        _facet_datetime("creationDate", r.get("creationDate")),
    )


def _emit_likes_comment(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(
        _blank("Person", r["person"]),
        "likes_comment",
        _blank("Comment", r["comment"]),
        _facet_datetime("creationDate", r.get("creationDate")),
    )


def _emit_has_interest(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(_blank("Person", r["person"]), "has_interest", _blank("Tag", r["tag"]))


def _emit_study_at(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(
        _blank("Person", r["person"]),
        "study_at",
        _blank("Organisation", r["organisation"]),
        _facet_int("classYear", r.get("classYear")),
    )


def _emit_work_at(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(
        _blank("Person", r["person"]),
        "work_at",
        _blank("Organisation", r["organisation"]),
        _facet_int("workFrom", r.get("workFrom")),
    )


def _emit_has_member(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(
        _blank("Forum", r["forum"]),
        "has_member",
        _blank("Person", r["person"]),
        _facet_datetime("joinDate", r.get("joinDate")),
    )


def _emit_forum_has_tag(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(_blank("Forum", r["forum"]), "forum_has_tag", _blank("Tag", r["tag"]))


def _emit_post_has_tag(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(_blank("Post", r["post"]), "post_has_tag", _blank("Tag", r["tag"]))


def _emit_comment_has_tag(r: dict[str, str]) -> Iterator[str]:
    yield _uid_triple(_blank("Comment", r["comment"]), "comment_has_tag", _blank("Tag", r["tag"]))


# ---------------------------------------------------------------------------
# Per-file specs. Each spec drives one ``_read_chunks(path, keys, ...)``
# pass; the emitter yields one or more N-Quad lines per row.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FileSpec:
    """One source CSV -> one emission pass over its rows.

    ``label`` is the user-facing task description; ``emitter`` is the
    callable that turns a row dict into N-Quad lines (vertex emitters yield
    type, properties, AND outgoing FK edges in one pass; edge file emitters
    yield exactly one edge triple).
    """

    csv_relpath: str
    keys: list[str]
    emitter: Any  # Callable[[dict[str, str]], Iterator[str]]
    label: str


# Order matters semantically: vertex files first (so blank nodes are seen
# alongside their type predicates), then junction files, then dedicated
# edge files. In practice Dgraph bulk doesn't care -- blank nodes are
# resolved by identity, not declaration order -- but reading the file in
# this order is easier on the reviewer's mental model.
FILE_STEPS: list[FileSpec] = [
    # --- Static vertex files (with their merged FK edges) ---
    FileSpec("static/place_0_0.csv", KEYS_PLACE, _emit_place, "Place + place_is_part_of"),
    FileSpec("static/tagclass_0_0.csv", KEYS_TAGCLASS, _emit_tagclass, "TagClass + is_subclass_of"),
    FileSpec("static/tag_0_0.csv", KEYS_TAG, _emit_tag, "Tag + has_type"),
    FileSpec(
        "static/organisation_0_0.csv",
        KEYS_ORGANISATION,
        _emit_organisation,
        "Organisation + organisation_is_located_in",
    ),
    # --- Dynamic vertex files (with their merged FK edges) ---
    FileSpec("dynamic/person_0_0.csv", KEYS_PERSON, _emit_person, "Person + person_is_located_in"),
    FileSpec("dynamic/forum_0_0.csv", KEYS_FORUM, _emit_forum, "Forum + has_moderator"),
    FileSpec(
        "dynamic/post_0_0.csv",
        KEYS_POST,
        _emit_post,
        "Post + post_has_creator + container_of + post_is_located_in",
    ),
    FileSpec(
        "dynamic/comment_0_0.csv",
        KEYS_COMMENT,
        _emit_comment,
        "Comment + comment_has_creator + comment_is_located_in + reply_of_*",
    ),
    # --- Multi-valued person properties (junction files) ---
    FileSpec("dynamic/person_email_emailaddress_0_0.csv", KEYS_PERSON_EMAIL, _emit_person_email, "Person.email"),
    FileSpec("dynamic/person_speaks_language_0_0.csv", KEYS_PERSON_SPEAKS, _emit_person_speaks, "Person.speaks"),
    # --- Dedicated edge files ---
    FileSpec("dynamic/person_knows_person_0_0.csv", KEYS_KNOWS, _emit_knows, "knows"),
    FileSpec("dynamic/person_likes_post_0_0.csv", KEYS_LIKES_POST, _emit_likes_post, "likes_post"),
    FileSpec("dynamic/person_likes_comment_0_0.csv", KEYS_LIKES_COMMENT, _emit_likes_comment, "likes_comment"),
    FileSpec("dynamic/person_hasInterest_tag_0_0.csv", KEYS_HAS_INTEREST, _emit_has_interest, "has_interest"),
    FileSpec("dynamic/person_studyAt_organisation_0_0.csv", KEYS_STUDY_AT, _emit_study_at, "study_at"),
    FileSpec("dynamic/person_workAt_organisation_0_0.csv", KEYS_WORK_AT, _emit_work_at, "work_at"),
    FileSpec("dynamic/forum_hasMember_person_0_0.csv", KEYS_HAS_MEMBER, _emit_has_member, "has_member"),
    FileSpec("dynamic/forum_hasTag_tag_0_0.csv", KEYS_FORUM_HAS_TAG, _emit_forum_has_tag, "forum_has_tag"),
    FileSpec("dynamic/post_hasTag_tag_0_0.csv", KEYS_POST_HAS_TAG, _emit_post_has_tag, "post_has_tag"),
    FileSpec("dynamic/comment_hasTag_tag_0_0.csv", KEYS_COMMENT_HAS_TAG, _emit_comment_has_tag, "comment_has_tag"),
]


class DgraphLoader:
    """Loads LDBC SNB SF1 into Dgraph via ``dgraph bulk``."""

    def __init__(self, client: DgraphClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"
        self.compose_path = PROJECT_ROOT / "docker" / "dgraph.compose.yml"

    async def aload(self) -> None:
        self._verify_dataset_present()

        # 1. Stage RDF + schema on the host.
        printer.task_start("Building RDF stage")
        rdf_total = self._build_stage()
        printer.task_done("Building RDF stage", detail=f"{rdf_total:,} triples")

        # 2. Ship stage into zero.
        printer.task_start("docker cp stage -> zero")
        await self._ship_stage_to_zero()
        printer.task_done("docker cp stage -> zero")

        # 3. Run dgraph bulk in zero.
        printer.task_start("dgraph bulk")
        await self._run_bulk()
        printer.task_done("dgraph bulk")

        # 4. Bring alpha up under the runtime profile.
        printer.task_start("Starting alpha")
        await self._start_alpha()
        printer.task_done("Starting alpha")

    # ------------------------------------------------------------------

    def _verify_dataset_present(self) -> None:
        if not self.dataset_root.exists():
            raise FileNotFoundError(
                f"Dataset directory not found on host: {self.dataset_root}\n"
                f"Download a SF1 archive from https://ldbcouncil.org/benchmarks/snb/datasets/ "
                f"with variant '{CSV_VARIANT}' and extract under data/raw/sf1/."
            )

    def _build_stage(self) -> int:
        """Stream every CSV through its emitter into ``snb.rdf.gz``.

        Memory stays bounded at ~one chunk × the per-row triple count: we
        write to gzip line-by-line, never accumulating in Python. Returns
        the total triple count for the user-facing summary.
        """
        if HOST_STAGING.exists():
            shutil.rmtree(HOST_STAGING)
        HOST_STAGING.mkdir(parents=True, exist_ok=True)

        (HOST_STAGING / "schema.txt").write_text(DQL_SCHEMA, encoding="utf-8")

        rdf_path = HOST_STAGING / "snb.rdf.gz"
        total = 0
        with gzip.open(rdf_path, "wt", encoding="utf-8") as fh:
            for spec in FILE_STEPS:
                csv_path = self.dataset_root / spec.csv_relpath
                if not csv_path.exists():
                    raise FileNotFoundError(f"Missing CSV: {csv_path}")
                for chunk in _read_chunks(csv_path, spec.keys, CHUNK_ROWS):
                    for row in chunk:
                        for triple in spec.emitter(row):
                            fh.write(triple)
                            fh.write("\n")
                            total += 1
        return total

    async def _ship_stage_to_zero(self) -> None:
        """Drop any pre-existing stage in the container, then copy fresh.

        ``docker cp`` against a path that already exists merges into it,
        which would leave stale files between runs (e.g., yesterday's
        ``snb.rdf.gz`` plus today's). Removing first via ``docker exec
        rm -rf`` keeps the inside-container view minimal.
        """
        await _run(
            ["docker", "exec", ZERO_CONTAINER, "rm", "-rf", CONTAINER_STAGING, CONTAINER_BULK_OUT],
            label="docker exec rm -rf",
        )
        await _run(
            ["docker", "exec", ZERO_CONTAINER, "mkdir", "-p", CONTAINER_STAGING],
            label="docker exec mkdir staging",
        )
        # ``docker cp <host-dir>/. <container>:<path>`` copies the contents
        # of <host-dir> into <path> (the trailing /. is the unix-tar idiom
        # docker honours). Without the /., it would copy <host-dir> as a
        # subdirectory.
        await _run(
            ["docker", "cp", f"{HOST_STAGING}/.", f"{ZERO_CONTAINER}:{CONTAINER_STAGING}"],
            label="docker cp",
        )

    async def _run_bulk(self) -> None:
        """Invoke ``dgraph bulk`` inside the zero container.

        ``--map_shards 1 --reduce_shards 1`` produces a single ``0/p``
        directory, which alpha's compose command points ``-p`` at.
        ``--replace_out`` clears the output directory before writing so
        re-runs against the same container don't see stale data alongside
        fresh data.
        """
        cmd = [
            "docker",
            "exec",
            ZERO_CONTAINER,
            "dgraph",
            "bulk",
            "--zero",
            "localhost:5080",
            "--files",
            CONTAINER_RDF_PATH,
            "--schema",
            CONTAINER_SCHEMA_PATH,
            "--out",
            CONTAINER_BULK_OUT,
            "--map_shards",
            "1",
            "--reduce_shards",
            "1",
            "--replace_out",
        ]
        await _run(cmd, label="dgraph bulk")

    async def _start_alpha(self) -> None:
        """Bring alpha up via the runtime profile, wait for gRPC listener.

        The compose's ``--profile runtime`` selector starts the alpha
        service on top of the already-running zero. We then poll alpha's
        logs for the gRPC listener bind line ("gRPC server started") so
        callers (verify, benchmark) can connect immediately on return.
        """
        await _run(
            [
                "docker",
                "compose",
                "-f",
                str(self.compose_path),
                "--profile",
                "runtime",
                "up",
                "-d",
            ],
            label="docker compose up alpha",
        )
        alpha_manager = ContainerManager(
            compose_path=self.compose_path,
            container_name=ALPHA_CONTAINER,
            health_check_indicators=ALPHA_HEALTH_INDICATORS,
            health_check_timeout=300.0,
        )
        # ``wait_for_healthy`` runs synchronously; offload to a thread so we
        # don't block the asyncio loop.
        await asyncio.to_thread(alpha_manager.wait_for_healthy)


async def _run(cmd: list[str], *, label: str) -> None:
    """Run ``cmd`` to completion; raise on non-zero exit with captured stderr."""
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(
            f"{label} failed (rc={proc.returncode})\n"
            f"  cmd: {' '.join(cmd)}\n"
            f"  stdout: {stdout.decode(errors='replace')[-2000:]}\n"
            f"  stderr: {stderr.decode(errors='replace')[-2000:]}"
        )
