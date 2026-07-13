"""Shared load-side temporal helpers.

The comparison layer (:mod:`graphonauts.base.compare`) already folds every stored
representation a driver hands back -- native ``datetime`` / ``date`` objects,
engine temporal objects, ISO strings, and plain epoch-millisecond integers --
onto one canonical value: integer epoch-milliseconds UTC. This module is its
load-side counterpart. It holds the two small conversions a loader or a test
needs *before* data reaches an engine, kept in one place so the eight adapters
do not each grow a private copy.

The dataset is loaded exclusively from the LDBC ``StringDateFormatter`` archives.
Their datetimes are ISO-8601 with an RFC-822-style ``+0000`` UTC offset
(``2010-02-14T15:32:10.447+0000``) and their dates are plain calendar dates
(``1989-12-03``); both denote UTC instants. Because the input is already ISO,
most adapters need no conversion at all -- they parse the string into their
native temporal type -- and this module stays deliberately thin.
"""

from datetime import UTC, datetime


def normalise_rfc3339_offset(value: str) -> str:
    """Rewrite an LDBC ``+0000`` UTC offset into strict RFC 3339 ``+00:00``.

    LDBC's ``StringDateFormatter`` emits the timezone offset without a colon
    (``+0000``), which some strict parsers reject: Dgraph's ``xs:dateTime``
    literal and, historically, ``datetime.fromisoformat`` before Python 3.11.
    This inserts the colon. A value already in ``+00:00`` / ``Z`` form, or with
    no offset at all (a date-only string), is returned unchanged, so the helper
    is safe to apply unconditionally.
    """
    if len(value) >= 5 and value[-5] in "+-" and value[-4:].isdigit():
        return f"{value[:-2]}:{value[-2:]}"
    return value


def iso_to_epoch_ms(value: str) -> int:
    """Integer epoch-milliseconds (UTC) for an ISO-8601 date or datetime.

    A date-only value (``1989-12-03``) is read as UTC midnight; a datetime that
    carries no offset is assumed UTC. The result is the same canonical form the
    comparison layer folds every engine's output onto, so this doubles as the
    independent ground-truth reference for the temporal round-trip test: parse
    the raw CSV cell here, and assert each engine's returned value folds to the
    identical integer.
    """
    dt = datetime.fromisoformat(normalise_rfc3339_offset(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return round(dt.timestamp() * 1000)
