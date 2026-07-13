"""Cross-engine temporal round-trip contract.

The date/datetime unification stores each engine's timestamps in whatever native
form its architecture intends -- Postgres ``timestamptz`` objects, Neo4j /
Memgraph / OrientDB / NebulaGraph native temporals surfaced by their drivers as
Python ``datetime`` / ``date``, ArangoDB ISO strings, Dgraph RFC 3339 strings,
Neo4j's ``.epochMillis`` projection -- and relies on one place,
``base/compare.py::canonical_cell``, to fold them all onto a single canonical
instant so ``compare`` can tell whether two engines returned the same data.

This test pins that contract to a known LDBC row (Person 933). It asserts that
the ground-truth epoch-ms derived from the raw StringDateFormatter CSV
(``base/temporal.iso_to_epoch_ms``) equals every representational form the eight
adapters actually hand back. A silent timezone or precision drift in any one
loader would break exactly one of these equalities -- something the count-based
``verify`` and the same-shift ``compare`` can both miss.

The forms below are the real per-engine shapes observed while migrating each
adapter (see ``docs/TEMPORAL_HANDLING.md``); this is the offline guardrail, while
``graphonauts compare <db> neo4j`` and the per-engine load probes are the live one.
"""

from datetime import UTC, date, datetime

from graphonauts.base.compare import canonical_cell
from graphonauts.base.temporal import iso_to_epoch_ms

# Person 933 in every SF1 archive: the raw StringDateFormatter cells.
RAW_CREATION_DATE = "2010-02-14T15:32:10.447+0000"
RAW_BIRTHDAY = "1989-12-03"

# Ground truth: epoch-ms UTC, derived from the raw StringDateFormatter cell by
# base/temporal.iso_to_epoch_ms (asserted directly below in TestGroundTruth).
CREATION_MS = 1_266_161_530_447
BIRTHDAY_MS = 628_646_400_000


class TestGroundTruth:
    """The ground-truth anchor derived straight from the raw CSV cell."""

    def test_creation_date_epoch_ms(self) -> None:
        assert iso_to_epoch_ms(RAW_CREATION_DATE) == CREATION_MS

    def test_birthday_epoch_ms(self) -> None:
        assert iso_to_epoch_ms(RAW_BIRTHDAY) == BIRTHDAY_MS


# Every per-engine ``creationDate`` return form -> must fold to CREATION_MS.
CREATION_FORMS = {
    "postgres timestamptz (aware datetime)": datetime(2010, 2, 14, 15, 32, 10, 447000, tzinfo=UTC),
    "orientdb/nebula native (aware datetime)": datetime(2010, 2, 14, 15, 32, 10, 447000, tzinfo=UTC),
    "naive-UTC datetime": datetime(2010, 2, 14, 15, 32, 10, 447000),
    "neo4j .epochMillis (int)": 1_266_161_530_447,
    "arangodb ISO Zulu string": "2010-02-14T15:32:10.447Z",
    "archive +0000 offset string": "2010-02-14T15:32:10.447+0000",
    "dgraph RFC3339 +00:00 string": "2010-02-14T15:32:10.447+00:00",
}

# Every per-engine ``birthday`` return form -> must fold to BIRTHDAY_MS.
BIRTHDAY_FORMS = {
    "postgres/neo4j/memgraph native date": date(1989, 12, 3),
    "arangodb / date-only string": "1989-12-03",
    "orientdb/nebula midnight-UTC datetime": datetime(1989, 12, 3, 0, 0, tzinfo=UTC),
    "dgraph datetime@midnight Zulu string": "1989-12-03T00:00:00Z",
    "neo4j toString(date)": "1989-12-03",
}


class TestCreationDateFolds:
    """Every engine's ``creationDate`` shape folds to the one canonical instant."""

    def test_all_forms(self) -> None:
        for label, value in CREATION_FORMS.items():
            assert canonical_cell(value) == CREATION_MS, f"{label} -> {canonical_cell(value)!r}"


class TestBirthdayFolds:
    """Every engine's ``birthday`` shape folds to the one canonical instant."""

    def test_all_forms(self) -> None:
        for label, value in BIRTHDAY_FORMS.items():
            assert canonical_cell(value) == BIRTHDAY_MS, f"{label} -> {canonical_cell(value)!r}"


class TestNoFalseCollisions:
    """Non-temporal integers and free text must pass through untouched.

    ``creationDate`` folds to a bare integer, so the normalizer must not also
    rewrite genuine integer columns (ids, counts) or content that merely looks
    date-ish -- otherwise distinct data would compare equal.
    """

    def test_ids_and_counts_pass_through(self) -> None:
        assert canonical_cell(933) == 933
        assert canonical_cell(CREATION_MS + 1) == CREATION_MS + 1

    def test_free_text_passes_through(self) -> None:
        assert canonical_cell("About Rupert Murdoch") == "About Rupert Murdoch"
        assert canonical_cell("2010 was a good year") == "2010 was a good year"
