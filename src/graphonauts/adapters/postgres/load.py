"""PostgreSQL native ETL: schema -> ``COPY`` per CSV -> indexes.

Strategy (see docs/loading/postgres.md):

1. Apply DDL **without** indexes.
2. ``COPY`` each LDBC SNB CSV into the matching table in dependency order
   (parents before children, since FK constraints are inline). asyncpg's
   ``copy_to_table`` streams the file directly to the server in libpq's text
   COPY format -- no client-side parsing.
3. After all data lands, create indexes (``INDEX_STATEMENTS``) and run
   ``ANALYZE`` so the planner has fresh statistics.

The CSV files are expected at::

    data/raw/sf1/social_network-sf1-CsvMergeForeign-StringDateFormatter/{static,dynamic}/

The exact layout (``_0_0`` shard suffixes, file-to-table mapping) is verified
at runtime: any missing file aborts the load with a clear message rather than
silently leaving the table empty. See ``docs/loading/postgres.md`` for
the file -> table mapping and the CSV column order each file is expected to
contain.
"""

from dataclasses import dataclass
from pathlib import Path

from graphonauts.adapters.postgres import CSV_VARIANT, DATA_RAW_PATH
from graphonauts.adapters.postgres._shared.schema import (
    CREATE_STATEMENTS,
    DROP_STATEMENT,
    INDEX_STATEMENTS,
)
from graphonauts.adapters.postgres.asyncpg.client import PostgresClient
from graphonauts.utils import printer


@dataclass(frozen=True)
class CopySpec:
    """One ``COPY`` step: which file goes into which table with which columns."""

    csv_relpath: str
    table: str
    columns: list[str]


# Dependency-ordered: parents before children so FK constraints succeed during COPY.
# Paths are relative to ``data/raw/sf1/<variant>/social_network/``.
COPY_SPECS: list[CopySpec] = [
    # --- Static ---
    CopySpec("static/place_0_0.csv", "place", ["id", "name", "url", "type", "partof_id"]),
    CopySpec("static/tagclass_0_0.csv", "tag_class", ["id", "name", "url", "subclass_of_id"]),
    CopySpec("static/tag_0_0.csv", "tag", ["id", "name", "url", "tag_class_id"]),
    CopySpec("static/organisation_0_0.csv", "organisation", ["id", "type", "name", "url", "place_id"]),
    # --- Dynamic vertices and their direct merged FKs ---
    CopySpec(
        "dynamic/person_0_0.csv",
        "person",
        [
            "id",
            "first_name",
            "last_name",
            "gender",
            "birthday",
            "creation_date",
            "location_ip",
            "browser_used",
            "place_id",
        ],
    ),
    CopySpec("dynamic/person_email_emailaddress_0_0.csv", "person_email", ["person_id", "email"]),
    CopySpec("dynamic/person_speaks_language_0_0.csv", "person_speaks", ["person_id", "language"]),
    CopySpec(
        "dynamic/forum_0_0.csv",
        "forum",
        ["id", "title", "creation_date", "moderator_person_id"],
    ),
    CopySpec(
        "dynamic/post_0_0.csv",
        "post",
        [
            "id",
            "image_file",
            "creation_date",
            "location_ip",
            "browser_used",
            "language",
            "content",
            "length",
            "creator_person_id",
            "forum_id",
            "place_id",
        ],
    ),
    CopySpec(
        "dynamic/comment_0_0.csv",
        "comment",
        [
            "id",
            "creation_date",
            "location_ip",
            "browser_used",
            "content",
            "length",
            "creator_person_id",
            "place_id",
            "reply_of_post_id",
            "reply_of_comment_id",
        ],
    ),
    # --- Edges (M-N or with edge properties) ---
    CopySpec("dynamic/person_knows_person_0_0.csv", "knows", ["person_id", "friend_id", "creation_date"]),
    CopySpec("dynamic/person_hasInterest_tag_0_0.csv", "has_interest", ["person_id", "tag_id"]),
    CopySpec("dynamic/person_studyAt_organisation_0_0.csv", "study_at", ["person_id", "organisation_id", "class_year"]),
    CopySpec("dynamic/person_workAt_organisation_0_0.csv", "work_at", ["person_id", "organisation_id", "work_from"]),
    CopySpec("dynamic/forum_hasMember_person_0_0.csv", "forum_has_member", ["forum_id", "person_id", "join_date"]),
    CopySpec("dynamic/forum_hasTag_tag_0_0.csv", "forum_has_tag", ["forum_id", "tag_id"]),
    CopySpec("dynamic/post_hasTag_tag_0_0.csv", "post_has_tag", ["post_id", "tag_id"]),
    CopySpec("dynamic/comment_hasTag_tag_0_0.csv", "comment_has_tag", ["comment_id", "tag_id"]),
    CopySpec("dynamic/person_likes_post_0_0.csv", "likes_post", ["person_id", "post_id", "creation_date"]),
    CopySpec("dynamic/person_likes_comment_0_0.csv", "likes_comment", ["person_id", "comment_id", "creation_date"]),
]


class PostgresLoader:
    """Loads LDBC SNB SF1 into PostgreSQL via asyncpg ``copy_to_table``.

    Usage::

        loader = PostgresLoader(PostgresClient())
        await loader.aload()
    """

    def __init__(self, client: PostgresClient) -> None:
        self.client = client
        self.dataset_root = DATA_RAW_PATH / "sf1" / f"social_network-sf1-{CSV_VARIANT}"

    async def aload(self) -> None:
        async with self:
            self._verify_dataset_present()

            printer.task_start("Creating schema")
            await self._acreate_schema()
            printer.task_done("Creating schema")

            for spec in COPY_SPECS:
                label = f"Loading {spec.table}"
                printer.task_start(label)
                count = await self._acopy(spec)
                printer.task_done(label, detail=f"{count:,} rows")

            printer.task_start("Creating indexes")
            await self._acreate_indexes()
            printer.task_done("Creating indexes")

            printer.task_start("Analyzing")
            await self.client.aexecute("ANALYZE")
            printer.task_done("Analyzing")

    async def aclear(self) -> None:
        await self.client.aexecute(DROP_STATEMENT)

    async def __aenter__(self) -> "PostgresLoader":
        self.client.connect()
        await self.client.aensure_pool()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback) -> None:  # type: ignore[no-untyped-def]
        await self.client.aclose()

    def _verify_dataset_present(self) -> None:
        if not self.dataset_root.exists():
            raise FileNotFoundError(
                f"Dataset directory not found: {self.dataset_root}\n"
                f"Download a SF1 archive from https://ldbcouncil.org/benchmarks/snb/datasets/ "
                f"with variant '{CSV_VARIANT}' and extract under data/raw/sf1/."
            )
        missing: list[Path] = [
            self.dataset_root / spec.csv_relpath
            for spec in COPY_SPECS
            if not (self.dataset_root / spec.csv_relpath).exists()
        ]
        if missing:
            sample = "\n  ".join(str(m) for m in missing[:5])
            more = f"\n  ... and {len(missing) - 5} more" if len(missing) > 5 else ""
            raise FileNotFoundError(f"Missing CSV files under {self.dataset_root}:\n  {sample}{more}")

    async def _acreate_schema(self) -> None:
        await self.client.aexecute(DROP_STATEMENT)
        for ddl in CREATE_STATEMENTS:
            await self.client.aexecute(ddl)

    async def _acreate_indexes(self) -> None:
        for ddl in INDEX_STATEMENTS:
            await self.client.aexecute(ddl)

    async def _acopy(self, spec: CopySpec) -> int:
        """Stream one CSV into its table via libpq COPY. Returns row count."""
        path = self.dataset_root / spec.csv_relpath
        pool = await self.client.aensure_pool()
        async with pool.acquire() as conn:
            async with conn.transaction():
                # LDBC CSVs are pipe-delimited with a header row.
                result = await conn.copy_to_table(
                    spec.table,
                    source=str(path),
                    columns=spec.columns,
                    format="csv",
                    delimiter="|",
                    header=True,
                    null="",
                )
        # asyncpg returns "COPY <n>"; parse the integer trailing token.
        try:
            return int(result.split()[-1])
        except (AttributeError, ValueError, IndexError):
            return 0
