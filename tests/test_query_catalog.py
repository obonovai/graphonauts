"""Integrity checks for the canonical query catalog and the SF1 expected counts.

The catalog is the single source of truth for what gets benchmarked and is keyed
by canonical id across every adapter, so duplicate ids or a missing category
would silently corrupt cross-DB comparison. The SF1 count invariants documented
in ``base/ldbc_snb.py`` are pinned here as assertions.
"""

from graphonauts.base.ldbc_snb import EXPECTED_COUNTS_SF1
from graphonauts.base.queries import (
    CATEGORIES,
    QUERY_CATALOG,
    get_all_canonical_ids,
    get_query,
)


def test_canonical_ids_are_unique() -> None:
    ids = [q.canonical_id for q in QUERY_CATALOG]
    assert len(ids) == len(set(ids)), "duplicate canonical_id in QUERY_CATALOG"


def test_every_category_is_represented() -> None:
    assert {q.category for q in QUERY_CATALOG} == set(CATEGORIES)


def test_every_query_category_is_valid() -> None:
    for q in QUERY_CATALOG:
        assert q.category in CATEGORIES


def test_get_query_resolves_every_catalog_entry() -> None:
    for q in QUERY_CATALOG:
        assert get_query(q.canonical_id) is q


def test_get_all_canonical_ids_matches_catalog_order() -> None:
    assert get_all_canonical_ids() == [q.canonical_id for q in QUERY_CATALOG]


def test_reply_of_partition_sums_to_comment_total() -> None:
    # Every comment replies to exactly one parent message (post or comment).
    c = EXPECTED_COUNTS_SF1
    assert c["REPLY_OF_POST"] + c["REPLY_OF_COMMENT"] == c["Comment"]


def test_one_to_one_edges_match_their_vertex_totals() -> None:
    # 1-N FK edges that are total functions of a vertex label.
    c = EXPECTED_COUNTS_SF1
    assert c["PERSON_IS_LOCATED_IN"] == c["Person"]
    assert c["HAS_MODERATOR"] == c["Forum"]
    assert c["CONTAINER_OF"] == c["Post"]
    assert c["POST_HAS_CREATOR"] == c["Post"]
    assert c["POST_IS_LOCATED_IN"] == c["Post"]
    assert c["COMMENT_HAS_CREATOR"] == c["Comment"]
    assert c["COMMENT_IS_LOCATED_IN"] == c["Comment"]
    assert c["HAS_TYPE"] == c["Tag"]
