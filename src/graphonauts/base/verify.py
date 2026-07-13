"""Verify-query dataclass shared across adapters.

Each adapter's ``verify.py`` module exposes a ``VERIFY_QUERIES`` list of
``VerifyQuery`` instances -- one per vertex label or edge type. The verify
command runs them, fetches a single integer count per query, and compares
against ``base.ldbc_snb.EXPECTED_COUNTS_SF1``.

The query string is database-specific; the ``entity`` field is the canonical
name used as the lookup key into ``EXPECTED_COUNTS_SF1`` and as a row label
in the verify output table.
"""

from dataclasses import dataclass


@dataclass
class VerifyQuery:
    """A single count query for one schema entity (vertex label or edge type).

    Attributes:
        entity: Canonical entity name (e.g. ``"Person"``, ``"KNOWS"``) used as
            the lookup key into ``base.ldbc_snb.EXPECTED_COUNTS_SF1`` and as a
            row label in the verify table.
        query: Database-specific count statement returning a single column
            named ``count``.
    """

    entity: str
    query: str
