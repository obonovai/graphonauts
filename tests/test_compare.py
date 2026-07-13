"""Tests for the cross-database result-equivalence normalizer.

The normalizer is the correctness core of the ``capture`` / ``compare`` pair:
it has to make a Postgres row (native ``datetime`` objects, serialised to ISO
strings on capture) and a Neo4j row (integer epoch-milliseconds via
``.epochMillis``) compare equal when they describe the same data. These tests
pin that behaviour down, plus the JSON-serialisation and diff surface.
"""

from datetime import UTC, date, datetime
from decimal import Decimal

from graphonauts.base.compare import compare_results, normalize_rows, to_jsonable

# 2010-06-01T00:00:00+00:00 in epoch-milliseconds. Cross-checked by hand:
# 1262304000 (2010-01-01 UTC) + 151 days * 86400 = 1275350400 s -> * 1000.
JUNE_1_2010_MILLIS = 1275350400000


class TestToJsonable:
    """``to_jsonable`` produces JSON-safe, human-readable values for capture."""

    def test_datetime_becomes_iso_string(self) -> None:
        dt = datetime(2010, 6, 1, 0, 0, 0, tzinfo=UTC)
        assert to_jsonable(dt) == "2010-06-01T00:00:00+00:00"

    def test_date_becomes_iso_date_string(self) -> None:
        assert to_jsonable(date(1980, 2, 14)) == "1980-02-14"

    def test_decimal_becomes_number(self) -> None:
        assert to_jsonable(Decimal("42")) == 42
        assert to_jsonable(Decimal("1.5")) == 1.5

    def test_bytes_becomes_hex(self) -> None:
        assert to_jsonable(b"\x01\xff") == "01ff"

    def test_scalars_pass_through(self) -> None:
        assert to_jsonable(933) == 933
        assert to_jsonable("Mahinda") == "Mahinda"
        assert to_jsonable(None) is None
        assert to_jsonable(True) is True

    def test_nested_containers(self) -> None:
        assert to_jsonable([Decimal("1"), date(1980, 2, 14)]) == [1, "1980-02-14"]
        assert to_jsonable({"birthday": date(1980, 2, 14)}) == {"birthday": "1980-02-14"}


class TestNormalizeRows:
    """Canonicalisation collapses representation gaps onto epoch-millis ints."""

    def test_iso_datetime_string_to_epoch_millis(self) -> None:
        rows = normalize_rows([{"creation_date": "2010-06-01T00:00:00+00:00"}])
        assert rows == [{"creation_date": JUNE_1_2010_MILLIS}]

    def test_naive_iso_string_assumed_utc(self) -> None:
        rows = normalize_rows([{"creation_date": "2010-06-01T00:00:00"}])
        assert rows == [{"creation_date": JUNE_1_2010_MILLIS}]

    def test_datetime_object_to_epoch_millis(self) -> None:
        dt = datetime(2010, 6, 1, tzinfo=UTC)
        assert normalize_rows([{"c": dt}]) == [{"c": JUNE_1_2010_MILLIS}]

    def test_plain_int_left_untouched(self) -> None:
        # Neo4j's ``.epochMillis`` already lands here; genuine ids/counts too.
        assert normalize_rows([{"id": 933, "count": 42}]) == [{"id": 933, "count": 42}]

    def test_date_string_to_midnight_utc_millis(self) -> None:
        expected = int(datetime(1980, 2, 14, tzinfo=UTC).timestamp() * 1000)
        assert normalize_rows([{"birthday": "1980-02-14"}]) == [{"birthday": expected}]

    def test_integral_float_coerced_to_int(self) -> None:
        assert normalize_rows([{"n": 42.0}]) == [{"n": 42}]

    def test_non_iso_string_left_as_is(self) -> None:
        assert normalize_rows([{"content": "about the war"}]) == [{"content": "about the war"}]


class TestCompareResults:
    """End-to-end verdicts on the shapes the two engines actually emit."""

    def test_postgres_iso_matches_neo4j_epoch_millis(self) -> None:
        # The core cross-engine case: same instant, different representation.
        pg = [{"id": 933, "creation_date": "2010-06-01T00:00:00+00:00"}]
        neo = [{"id": 933, "creation_date": JUNE_1_2010_MILLIS}]
        result = compare_results(pg, neo, ordered=True)
        assert result.data_match is True
        assert result.columns_match is True
        assert result.row_count_match is True

    def test_order_insensitive_match(self) -> None:
        a = [{"id": 1}, {"id": 2}, {"id": 3}]
        b = [{"id": 3}, {"id": 1}, {"id": 2}]
        result = compare_results(a, b, ordered=False)
        assert result.data_match is True
        assert result.order_match is False

    def test_order_sensitive_reported_separately(self) -> None:
        a = [{"id": 1}, {"id": 2}]
        b = [{"id": 2}, {"id": 1}]
        result = compare_results(a, b, ordered=True)
        assert result.data_match is True  # multiset still equal
        assert result.order_match is False

    def test_row_count_mismatch(self) -> None:
        result = compare_results([{"id": 1}], [{"id": 1}, {"id": 2}], ordered=False)
        assert result.data_match is False
        assert result.row_count_match is False
        assert result.row_count_a == 1
        assert result.row_count_b == 2

    def test_column_mismatch(self) -> None:
        result = compare_results([{"id": 1, "name": "x"}], [{"id": 1}], ordered=False)
        assert result.columns_match is False

    def test_value_mismatch_surfaces_samples(self) -> None:
        a = [{"id": 1}, {"id": 2}]
        b = [{"id": 1}, {"id": 99}]
        result = compare_results(a, b, ordered=False)
        assert result.data_match is False
        # The differing rows should show up in the samples.
        assert result.sample_only_in_a
        assert result.sample_only_in_b

    def test_list_valued_cells_compare(self) -> None:
        # Q-G3 / Q-G5 return array columns (intermediate_ids); must be hashable
        # for the multiset compare.
        a = [{"path": [1, 2, 3]}]
        b = [{"path": [1, 2, 3]}]
        assert compare_results(a, b, ordered=True).data_match is True
