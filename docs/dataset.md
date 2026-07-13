# Dataset: LDBC SNB Interactive v1, SF1

The benchmark loads the LDBC Social Network Benchmark (SNB) Interactive v1
dataset at scale factor 1 (SF1). This document owns the dataset itself: the
vertex/edge schema of the published social graph, the exact SF1 cardinalities
the framework asserts against, the on-disk CSV archive variants and which
database consumes which variant, and the property types (temporal, multi-valued,
and deliberately-integer year columns). All schema and cardinality facts here
are traceable to `src/graphonauts/base/ldbc_snb.py`, the database-agnostic
source of truth that every adapter verifies against, and to direct inspection of
the archive CSVs under `data/raw/sf1/`.

## Scope

This doc covers *what the data is*. Adjacent concerns live in sibling docs and
are not restated here:

- How each engine ingests the archive: [loading overview](loading/overview.md)
  and the per-database pages under `docs/loading/`.
- Cross-database temporal reconciliation (how native temporals, ISO strings, and
  epoch-ms are folded to a canonical form): [temporal](temporal.md).
- Known cross-DB representation mismatches surfaced during verification:
  [inconsistencies](inconsistencies.md).
- The benchmark query catalog and its SF1-locked parameters:
  [queries](queries.md).

## Schema

The dataset is the LDBC SNB Interactive v1 social graph. The framework models it
as 8 vertex labels and 23 counted edge relationship types
(`src/graphonauts/base/ldbc_snb.py:59-97`).

### Vertex labels

`VERTEX_LABELS` (`src/graphonauts/base/ldbc_snb.py:59-68`):

`Person`, `Forum`, `Post`, `Comment`, `Tag`, `TagClass`, `Place`,
`Organisation`.

Two of these labels are unions discriminated by a `type` column in the archive
(`src/graphonauts/base/ldbc_snb.py:40-45`):

- `Place` = `Country | City | Continent` (column `type`).
- `Organisation` = `University | Company` (column `type`).

The verify gate counts at the parent level; per-subtype counts are not asserted
(`src/graphonauts/base/ldbc_snb.py:44-45`).

### Edge relationship types

`EDGE_TYPES` (`src/graphonauts/base/ldbc_snb.py:73-97`). Where a single LDBC
relationship name spans multiple endpoint pairs, the framework counts them
separately with an endpoint suffix -- e.g. `LIKES_POST` vs `LIKES_COMMENT`,
`REPLY_OF_POST` vs `REPLY_OF_COMMENT` (`src/graphonauts/base/ldbc_snb.py:70-72`):

`KNOWS`, `LIKES_POST`, `LIKES_COMMENT`, `HAS_INTEREST`, `STUDY_AT`, `WORK_AT`,
`PERSON_IS_LOCATED_IN`, `HAS_MODERATOR`, `HAS_MEMBER`, `CONTAINER_OF`,
`FORUM_HAS_TAG`, `POST_HAS_TAG`, `POST_HAS_CREATOR`, `POST_IS_LOCATED_IN`,
`COMMENT_HAS_CREATOR`, `COMMENT_IS_LOCATED_IN`, `COMMENT_HAS_TAG`,
`REPLY_OF_POST`, `REPLY_OF_COMMENT`, `PLACE_IS_PART_OF`, `HAS_TYPE`,
`IS_SUBCLASS_OF`, `ORGANISATION_IS_LOCATED_IN`.

## SF1 cardinalities

`EXPECTED_COUNTS_SF1` (`src/graphonauts/base/ldbc_snb.py:168-206`) holds the
locked reference counts. Per the module note, `graphonauts verify postgres` and
`graphonauts verify neo4j` both produced these exact counts on the SF1 archives
downloaded from ldbcouncil.org (verified 2026-05-07), and the two adapters
agreed on every shared entity -- the first cross-DB consistency check the
framework provides (`src/graphonauts/base/ldbc_snb.py:142-146`). Any entity not
present in the dict is treated as "no expected count configured": its actual
count is printed but not asserted (`src/graphonauts/base/ldbc_snb.py:148-151`).

### Vertices

| Vertex label | SF1 count |
| --- | --- |
| Person | 9,892 |
| Forum | 90,492 |
| Post | 1,003,605 |
| Comment | 2,052,169 |
| Tag | 16,080 |
| TagClass | 71 |
| Place | 1,460 |
| Organisation | 7,955 |

### Multi-valued person properties

Counted per row (one row per `(person, value)` pair). Present as separate
junction CSVs only in the `CsvMergeForeign` archive; in `CsvCompositeMergeForeign`
they are inlined (see [Archive variants](#archive-variants)).

| Property | SF1 row count |
| --- | --- |
| Person_email (`email`) | 20,975 |
| Person_speaks (`speaks` / `language`) | 21,784 |

### Edges

| Edge type | SF1 count |
| --- | --- |
| KNOWS | 180,623 |
| LIKES_POST | 751,677 |
| LIKES_COMMENT | 1,438,418 |
| HAS_INTEREST | 229,166 |
| STUDY_AT | 7,949 |
| WORK_AT | 21,654 |
| HAS_MEMBER | 1,611,869 |
| FORUM_HAS_TAG | 309,766 |
| POST_HAS_TAG | 713,258 |
| COMMENT_HAS_TAG | 2,698,393 |
| PERSON_IS_LOCATED_IN | 9,892 |
| HAS_MODERATOR | 90,492 |
| CONTAINER_OF | 1,003,605 |
| POST_HAS_CREATOR | 1,003,605 |
| POST_IS_LOCATED_IN | 1,003,605 |
| COMMENT_HAS_CREATOR | 2,052,169 |
| COMMENT_IS_LOCATED_IN | 2,052,169 |
| REPLY_OF_POST | 1,011,420 |
| REPLY_OF_COMMENT | 1,040,749 |
| PLACE_IS_PART_OF | 1,454 |
| HAS_TYPE | 16,080 |
| IS_SUBCLASS_OF | 70 |
| ORGANISATION_IS_LOCATED_IN | 7,955 |

### Sanity invariants

These relationships between counts are documented as debugging invariants
(`src/graphonauts/base/ldbc_snb.py:153-161`) and hold against the table above:

- `REPLY_OF_POST + REPLY_OF_COMMENT == Comment` (1,011,420 + 1,040,749 =
  2,052,169): every comment replies to exactly one parent message.
- `PERSON_IS_LOCATED_IN == Person` (9,892): every person has a city.
- `HAS_MODERATOR == Forum` (90,492): every forum has a moderator.
- `CONTAINER_OF == POST_HAS_CREATOR == POST_IS_LOCATED_IN == Post` (1,003,605).
- `COMMENT_HAS_CREATOR == COMMENT_IS_LOCATED_IN == Comment` (2,052,169).
- `ORGANISATION_IS_LOCATED_IN == Organisation` (7,955).
- `HAS_TYPE == Tag` (16,080): every tag has a type.

## Property types

The archive columns carry three kinds of value that a loader must treat
distinctly. The database-agnostic contract lives in
`src/graphonauts/base/ldbc_snb.py:107-136`; the samples below come from direct
inspection of the SF1 CSVs.

### Temporal columns

`TEMPORAL_COLUMNS` (`src/graphonauts/base/ldbc_snb.py:128-133`) enumerates the
columns a loader parses into its engine's native temporal type. All instants are
UTC (`src/graphonauts/base/ldbc_snb.py:118`).

| Column | Kind | Precision | Appears on |
| --- | --- | --- | --- |
| `birthday` | DATE | calendar date, no time | Person |
| `creationDate` | DATETIME | millisecond | Person, Forum, Post, Comment; KNOWS, LIKES_POST, LIKES_COMMENT edges |
| `joinDate` | DATETIME | millisecond | HAS_MEMBER edge |

Column-to-entity attribution above is from
`src/graphonauts/base/ldbc_snb.py:119-122` and confirmed by the CSV headers:
`birthday` and `creationDate` in `person_0_0.csv`; `creationDate` in
`forum_0_0.csv`, `post_0_0.csv`, `comment_0_0.csv`,
`person_knows_person_0_0.csv`, and `person_likes_post_0_0.csv` /
`person_likes_comment_0_0.csv`; `joinDate` in `forum_hasMember_person_0_0.csv`.

In the `StringDateFormatter` archives, `birthday` ships as a bare calendar date
(`1989-12-03`) and DATETIME columns ship as ISO-8601 with an explicit UTC offset
(`2010-02-14T15:32:10.447+0000`) (`src/graphonauts/base/ldbc_snb.py:120-122`,
confirmed in `person_0_0.csv`).

### Multi-valued columns

Two Person properties are multi-valued: `email` and `speaks` (language)
(`PERSON_MULTIVALUED`, `src/graphonauts/base/ldbc_snb.py:102-105`). Their on-disk
representation depends on the archive variant:

- `CsvCompositeMergeForeign`: inlined into `person_0_0.csv` as semicolon-joined
  columns `language` and `email` -- e.g. `si;en` and
  `Mahinda933@boarderzone.com;Mahinda933@hotmail.com;...`.
- `CsvMergeForeign`: split into junction CSVs `person_speaks_language_0_0.csv`
  (`Person.id|language`, one row per pair) and
  `person_email_emailaddress_0_0.csv` (`Person.id|email`, one row per pair). The
  SF1 row counts (21,784 and 20,975) are the counts of these junction rows.

### Integer-year columns (not temporal)

Two columns look date-like but are plain integer years and are explicitly
excluded from temporal parsing so a future loader edit does not wrap them in a
datetime constructor (`NON_TEMPORAL_YEAR_COLUMNS`,
`src/graphonauts/base/ldbc_snb.py:124-126`, `135-136`):

| Column | Edge CSV | Sample |
| --- | --- | --- |
| `classYear` | `person_studyAt_organisation_0_0.csv` (STUDY_AT) | `2011` |
| `workFrom` | `person_workAt_organisation_0_0.csv` (WORK_AT) | `2013` |

Both are confirmed as bare four-digit integers in the archive CSV rows.

## Archive variants

Every adapter in this project loads a `StringDateFormatter` archive (ISO-8601
dates), so each loader is a clean "parse ISO -> the engine's native temporal
type" with no epoch construction (`src/graphonauts/base/ldbc_snb.py:14-23`). The
archives differ along a single axis -- the foreign-key / multi-value layout
(`CsvMergeForeign` vs `CsvCompositeMergeForeign`), chosen per database by data
model (`src/graphonauts/base/ldbc_snb.py:25-34`):

| Archive variant | Multi-value layout | Databases |
| --- | --- | --- |
| `CsvMergeForeign-StringDateFormatter` | `email` / `language` as separate junction CSVs (matches relational junction tables and Dgraph repeated-predicate triples) | Postgres, Dgraph |
| `CsvCompositeMergeForeign-StringDateFormatter` | `email` / `language` merged inline as semicolon-joined columns (matches property-graph lists, document arrays, OrientDB `EMBEDDEDLIST`) | Neo4j, Memgraph, ArangoDB, OrientDB, NebulaGraph, Gremlin |

The database-to-variant mapping above is from
`src/graphonauts/base/ldbc_snb.py:28-34`. Each adapter also declares its own
`CSV_VARIANT` in its package `__init__.py`
(`src/graphonauts/base/ldbc_snb.py:16-17`); this doc does not enumerate those
declarations -- see the per-database pages under `docs/loading/`.

### On-disk directories

Both required archives are downloaded by the user from ldbcouncil.org and
extracted under `data/raw/sf1/<variant>/`
(`src/graphonauts/base/ldbc_snb.py:37-38`). The two loaded archive directories
(prefixed `social_network-sf1-`) are:

- `social_network-sf1-CsvMergeForeign-StringDateFormatter/`
- `social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/`

Each archive splits its CSVs into two subdirectories plus SF1 update-stream and
parameter files (`params.ini`, `updateStream.properties`,
`updateStream_0_0_forum.csv`, `updateStream_0_0_person.csv`), which are not part
of the loaded static/dynamic graph:

- `static/` -- reference entities that do not change over the simulated window:
  `organisation_0_0.csv`, `place_0_0.csv`, `tag_0_0.csv`, `tagclass_0_0.csv`.
- `dynamic/` -- the person-generated graph: `person_0_0.csv`, `forum_0_0.csv`,
  `post_0_0.csv`, `comment_0_0.csv`, and the relationship CSVs
  (`person_knows_person_0_0.csv`, `person_likes_post_0_0.csv`,
  `person_likes_comment_0_0.csv`, `person_hasInterest_tag_0_0.csv`,
  `person_studyAt_organisation_0_0.csv`, `person_workAt_organisation_0_0.csv`,
  `forum_hasMember_person_0_0.csv`, `forum_hasTag_tag_0_0.csv`,
  `post_hasTag_tag_0_0.csv`, `comment_hasTag_tag_0_0.csv`). The `CsvMergeForeign`
  archive additionally has `person_email_emailaddress_0_0.csv` and
  `person_speaks_language_0_0.csv`; the two `CsvComposite*` archives do not.

### Column layouts by entity

All CSVs are pipe-delimited (`|`) with a header row. Headers verified by direct
inspection of the `CsvCompositeMergeForeign-StringDateFormatter` archive (the
`CsvMergeForeign` person table drops the trailing `language` / `email` columns,
as noted above):

| CSV | Header columns |
| --- | --- |
| `person_0_0.csv` (Composite) | `id, firstName, lastName, gender, birthday, creationDate, locationIP, browserUsed, place, language, email` |
| `person_0_0.csv` (Merge) | `id, firstName, lastName, gender, birthday, creationDate, locationIP, browserUsed, place` |
| `forum_0_0.csv` | `id, title, creationDate, moderator` |
| `post_0_0.csv` | `id, imageFile, creationDate, locationIP, browserUsed, language, content, length, creator, Forum.id, place` |
| `comment_0_0.csv` | `id, creationDate, locationIP, browserUsed, content, length, creator, place, replyOfPost, replyOfComment` |
| `organisation_0_0.csv` | `id, type, name, url, place` |
| `place_0_0.csv` | `id, name, url, type, isPartOf` |
| `tag_0_0.csv` | `id, name, url, hasType` |
| `tagclass_0_0.csv` | `id, name, url, isSubclassOf` |
| `person_knows_person_0_0.csv` | `Person.id, Person.id, creationDate` |
| `person_likes_post_0_0.csv` | `Person.id, Post.id, creationDate` |
| `person_likes_comment_0_0.csv` | `Person.id, Comment.id, creationDate` |
| `forum_hasMember_person_0_0.csv` | `Forum.id, Person.id, joinDate` |
| `person_hasInterest_tag_0_0.csv` | `Person.id, Tag.id` |
| `person_studyAt_organisation_0_0.csv` | `Person.id, Organisation.id, classYear` |
| `person_workAt_organisation_0_0.csv` | `Person.id, Organisation.id, workFrom` |
| `comment_hasTag_tag_0_0.csv` | `Comment.id, Tag.id` |

`comment_0_0.csv` carries exactly one of `replyOfPost` / `replyOfComment`
populated per row (the other is empty), which is the on-disk form of the
`REPLY_OF_POST` / `REPLY_OF_COMMENT` split counted separately in the cardinality
table.
