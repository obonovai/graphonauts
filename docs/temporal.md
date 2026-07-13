# Temporal contract

The benchmark loads one LDBC SNB dataset into eight engines and cross-checks that
they return the same data. Temporal values are the one axis where "the same data"
is not the same bytes: an instant that Postgres hands back as an aware `datetime`,
Neo4j as an integer, ArangoDB as an ISO string, and OrientDB as a native
`DATETIME` are all the *same instant*, and the framework must treat them as equal
without forcing every engine to store them identically. This document defines the
two-layer model that resolves that: **idiomatic per-engine storage**, plus a
single **canonical epoch-milliseconds-UTC fold** applied only when comparing
engines. Layer 1 lets each adapter store temporals the way its architecture
intends; layer 2, `base/compare.py::canonical_cell`, erases every representational
difference in exactly one place so the storage choices at layer 1 are safe by
construction.

## Scope

This doc owns the temporal *equivalence contract* and how each representation
folds. It does not own:

- the full catalogue of cross-engine result divergences -- see
  [inconsistencies](inconsistencies.md);
- per-database load mechanics (schema, importer, offset rewrites) -- see the
  [loading overview](loading/overview.md) and each `docs/loading/<db>.md`;
- what the temporal columns mean in the dataset -- see [dataset](dataset.md).

Adjacent siblings: [architecture](architecture.md), [queries](queries.md),
[docs index](README.md), [project hub](../README.md).

## Which columns are temporal

The database-agnostic map is `base/ldbc_snb.py::TEMPORAL_COLUMNS`
(`base/ldbc_snb.py:128`):

| Column | Kind | Appears on |
|---|---|---|
| `birthday` | `DATE` | Person |
| `creationDate` | `DATETIME` (ms precision) | Person, Forum, Post, Comment, and the KNOWS / LIKES_POST / LIKES_COMMENT edges |
| `joinDate` | `DATETIME` | HAS_MEMBER |

`classYear` and `workFrom` *look* date-ish but are plain integer years in the
archive (`2011`, `2013`). They are listed as an explicit exclusion,
`NON_TEMPORAL_YEAR_COLUMNS` (`base/ldbc_snb.py:135`), so a future loader edit does
not wrap them in a datetime constructor and they stay integers everywhere.

## Layer 1 -- idiomatic storage

The dataset is loaded exclusively from the LDBC `StringDateFormatter` archives.
Their datetimes are ISO-8601 with an RFC-822-style `+0000` UTC offset
(`2010-02-14T15:32:10.447+0000`) and their dates are plain calendar dates
(`1989-12-03`); both denote UTC instants (`base/temporal.py:11-16`). Because the
input is already ISO, most adapters need no conversion: they parse the string into
their native temporal type. Engines without a native date type store the ISO
string. There are no epoch surrogates at storage time and no query-time date
arithmetic where the engine can compare natively.

### The one correctness invariant: UTC everywhere

The fold treats a timezone-naive datetime as UTC (`_dt_to_millis`,
`base/compare.py:89-93`; and `iso_to_epoch_ms`, `base/temporal.py::iso_to_epoch_ms`). So the
single property that must hold for the fold to be sound is that every engine
stores and returns instants in UTC. Timezone-aware engines carry the offset
explicitly and are safe automatically; timezone-naive engines must be pinned to
UTC by their load path. Millisecond precision must survive end-to-end -- see the
OrientDB REST note below for the one place this is non-trivial.

## Layer 2 -- the canonical fold

`base/compare.py::canonical_cell` (`base/compare.py:96-131`) reduces every cell to
its canonical, comparable form. For temporals the canonical form is **integer
epoch-milliseconds UTC**. The function dispatches on Python type:

| Input | Handling | Source |
|---|---|---|
| `bool` | returned unchanged (before the `int` branch, so `True`/`False` are not coerced) | `base/compare.py:105-106` |
| `datetime` | `_dt_to_millis` -- naive assumed UTC | `base/compare.py:107-108` |
| `date` | promoted to UTC-midnight `datetime`, then `_dt_to_millis` | `base/compare.py:109-110` |
| `Decimal` / `float` | integral values collapse to `int`, else `float` | `base/compare.py:111-114` |
| `int` | passed through unchanged | `base/compare.py:115-116` |
| `str` matching `_ISO_RE` | parsed (`Z` rewritten to `+00:00`) then `_dt_to_millis`; on `ValueError` the string is returned unchanged | `base/compare.py:117-123` |
| `str` not matching `_ISO_RE` | returned unchanged | `base/compare.py:123` |
| `list` / `dict` | recurse element-wise | `base/compare.py:124-127` |
| driver temporal object | via `to_native()` duck-type, then recurse | `base/compare.py:128-130` |

The ISO detector `_ISO_RE` (`base/compare.py:44-47`) is deliberately strict -- it
requires a leading `YYYY-MM-DD` and an optional `[T ]HH:MM[:SS[.ffffff]][offset]`
tail -- so free-text content columns are never mistaken for a timestamp. This is
what keeps the fold from creating false collisions: genuine integers (ids, counts,
and Neo4j's already-converted `.epochMillis` timestamps) pass straight through,
and date-ish prose such as `"2010 was a good year"` is left as a string
(`tests/test_temporal_roundtrip.py::test_free_text_passes_through`). The fold relies on there being no
ambiguity to resolve: nothing that is a plain integer on one side arrives as a
timestamp on the other (`base/compare.py:22-25`).

`canonical_cell` accepts both raw driver values and the already-serialised values
read back from a capture file, so it is correct whether called at compare time or
directly in tests (`base/compare.py:100-104`). `normalize_rows` applies it to
every cell of every row (`base/compare.py:134-136`), and `compare_results` judges
equivalence as an order-insensitive multiset (`base/compare.py:210`), so queries
without a defined `ORDER BY` do not report false mismatches (`base/compare.py:27-30`).

### Separate concern: capture serialisation

`to_jsonable` (`base/compare.py:50-80`) is the inverse-intent sibling of the fold.
It *preserves* human-readable shape -- a `datetime` becomes an ISO string, an
integer stays an integer -- so the `capture` command can persist a result set a
human can eyeball. Equivalence checking uses `canonical_cell`, not `to_jsonable`.

## How each representation folds

Ground truth for LDBC Person 933, derived independently from the raw
`StringDateFormatter` CSV cell by `base/temporal.py::iso_to_epoch_ms` and pinned in
`tests/test_temporal_roundtrip.py`:

- `birthday` `1989-12-03` -> `628646400000` (`tests/test_temporal_roundtrip.py:30,35,45`)
- `creationDate` `2010-02-14T15:32:10.447+0000` -> `1266161530447` (`tests/test_temporal_roundtrip.py:29,34,42`)

The round-trip test enumerates the real per-engine return shapes observed while
migrating each adapter and asserts each folds to the ground-truth integer. The
following two tables reproduce those shapes verbatim from
`tests/test_temporal_roundtrip.py:55-72`.

`creationDate` -- every form must fold to `1266161530447`:

| Engine / form | Value handed back | Fold |
|---|---|---|
| Postgres `timestamptz` (aware `datetime`) | `datetime(2010,2,14,15,32,10,447000, tzinfo=UTC)` | ✅ |
| OrientDB / NebulaGraph native (aware `datetime`) | `datetime(2010,2,14,15,32,10,447000, tzinfo=UTC)` | ✅ |
| naive-UTC `datetime` | `datetime(2010,2,14,15,32,10,447000)` | ✅ |
| Neo4j `.epochMillis` (int) | `1266161530447` | ✅ |
| ArangoDB ISO Zulu string | `"2010-02-14T15:32:10.447Z"` | ✅ |
| archive `+0000` offset string | `"2010-02-14T15:32:10.447+0000"` | ✅ |
| Dgraph RFC 3339 `+00:00` string | `"2010-02-14T15:32:10.447+00:00"` | ✅ |

`birthday` -- every form must fold to `628646400000`:

| Engine / form | Value handed back | Fold |
|---|---|---|
| Postgres / Neo4j / Memgraph native `date` | `date(1989,12,3)` | ✅ |
| ArangoDB / date-only string | `"1989-12-03"` | ✅ |
| OrientDB / NebulaGraph midnight-UTC `datetime` | `datetime(1989,12,3,0,0, tzinfo=UTC)` | ✅ |
| Dgraph `datetime`@midnight Zulu string | `"1989-12-03T00:00:00Z"` | ✅ |
| Neo4j `toString(date)` | `"1989-12-03"` | ✅ |

Two engine-specific storage facts are load-time concerns but explain forms above,
and are verified in adapter source:

- **ArangoDB** has no native date type, so it stores the ISO string, rewriting the
  trailing `+0000` to `Z` at load via `_iso_zulu` (`adapters/arangodb/load.py:275,289`).
  This is required, not cosmetic: ArangoDB's `DATE_TIMESTAMP` returns `null` for
  the bare `+0000` offset (`adapters/arangodb/load.py:282-283`).
- **OrientDB over REST** would serialise a millisecond instant lossily. Its
  out-of-the-box datetime format is `yyyy-MM-dd HH:mm:ss` -- no timezone, second
  precision only -- so `…15:32:10.447Z` renders as `…15:32:10` and the milliseconds
  are unrecoverable client-side (`adapters/orientdb/_shared/schema.py:204-210`).
  The load path pins an ISO-8601-with-milliseconds format via `ALTER DATABASE
  DATETIMEFORMAT` (`adapters/orientdb/load.py:378-382`,
  `adapters/orientdb/_shared/schema.py:200`). The binary drivers decode the native
  wire value directly and ignore the setting.

## Shared load-side helpers

`base/temporal.py` holds the two conversions a loader or test needs *before* data
reaches an engine, kept in one place so the adapters do not each grow a private
copy (`base/temporal.py:5-9`):

- `normalise_rfc3339_offset` (`base/temporal.py:25-37`) rewrites the LDBC `+0000`
  offset to strict RFC 3339 `+00:00`. A value already in `+00:00` / `Z` form, or
  with no offset (a date-only string), is returned unchanged, so it is safe to
  apply unconditionally. It is used by the Dgraph and OrientDB load paths
  (`adapters/dgraph/load.py`, `adapters/orientdb/_shared/csv_specs.py`).
- `iso_to_epoch_ms` (`base/temporal.py::iso_to_epoch_ms`) computes the canonical epoch-ms for
  an ISO date or datetime, reading a date-only value as UTC midnight and an
  offset-less datetime as UTC. It is the *independent* ground-truth reference for
  the round-trip test -- parse the raw CSV cell here, assert each engine's returned
  value folds to the identical integer via `canonical_cell`.

Note that `iso_to_epoch_ms` and `canonical_cell` are separate implementations of
the same intent: the former parses raw ISO input, the latter dispatches on Python
type. The round-trip test asserts they agree on the anchor row, which is the point
-- a silent drift in either would break the equality.

## Verification

`tests/test_temporal_roundtrip.py` is the offline guardrail. It pins:

- the ground-truth anchor: `iso_to_epoch_ms(RAW_CREATION_DATE) == 1266161530447`
  and `iso_to_epoch_ms(RAW_BIRTHDAY) == 628646400000`
  (`tests/test_temporal_roundtrip.py:32-51`);
- that every per-engine return form in the two tables above folds to the anchor
  (`tests/test_temporal_roundtrip.py:75-88`);
- that non-temporal integers and free text pass through untouched -- no false
  collisions (`tests/test_temporal_roundtrip.py::TestNoFalseCollisions`).

The live counterpart is `graphonauts compare <db> neo4j`, which folds both result
sets through `canonical_cell` before the multiset comparison, plus the per-engine
load probes. For the full divergence catalogue those comparisons surface, see
[inconsistencies](inconsistencies.md).
