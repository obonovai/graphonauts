"""Pydantic models used by the ArangoDB OGM adapter's queries.

Each canonical query that exercises this adapter hydrates its result
rows through one of the models declared here. The model schema matches
the projection the AQL emits, so ``model_validate`` is guaranteed to
succeed on the engine's response shape -- the only failure mode at
validation time would indicate a real data-integrity issue, which is
itself an honest finding.

Models are intentionally narrow: one schema per query (shared only when
two queries project a byte-identical shape), declaring only the columns
the AQL projects. A wide ``PersonFull`` model shared across every query
would force pydantic to validate (and default-construct) columns the
query never returns, taxing hydration in proportion to columns the engine
doesn't even send. Per-query slim models keep the OGM tax honest -- it
measures only the cost of validating the columns the query actually
produces.

Temporal fields are typed ``str``: the ArangoDB loader has no native date
type and stores every timestamp as an ISO-8601 string (``creationDate`` /
``joinDate`` as ``YYYY-MM-DDTHH:MM:SS.sssZ``, ``birthday`` as
``YYYY-MM-DD``). The reconciled queries return those columns untouched;
the cross-DB equivalence checker (``base/compare.py``) folds the ISO
strings onto epoch-milliseconds, the same canonical form Neo4j's
``.epochMillis`` produces, so a raw ISO string still compares equal to
the reference.

Field names use the project-canonical snake_case so the hydrated rows
match the cross-DB result-equivalence shape every adapter emits.
"""

from pydantic import BaseModel, ConfigDict


class PersonLookup(BaseModel):
    """Q-S1 point lookup: ``{ id, first_name, last_name, birthday, creation_date }``.

    The reconciled Q-S1 projection widened from three columns to five
    (``birthday`` and ``creation_date`` added). ``birthday`` and
    ``creation_date`` are ISO strings as stored.
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str
    last_name: str
    birthday: str
    creation_date: str


class Person(BaseModel):
    """Q-S2 non-indexed scan: ``{ id, first_name, last_name }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str
    last_name: str


class PostRange(BaseModel):
    """Q-S3 indexed range over ``Post.creationDate``: ``{ id, creation_date, content }``.

    Reconciled Q-S3 moved off ``Person.creationDate`` onto the
    ``Post.creationDate`` half-open range and projects ``content``, which the
    AQL coalesces ``"" -> null`` (image-only posts carry an empty body that
    the reference engines surface as ``null``), so the field is optional.
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    creation_date: str
    content: str | None


class PersonLocationIP(BaseModel):
    """Q-S4 non-indexed prefix scan: ``{ id, location_ip }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    location_ip: str


class PersonRange(BaseModel):
    """Q-S5 / Q-M1 creationDate projection: ``{ id, creation_date }``.

    Shared by the two ``creationDate``-sorted person projections (paginated
    Q-S5 and top-N Q-M1) because their row shapes are byte-identical.
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    creation_date: str


class PersonEmail(BaseModel):
    """Q-S6 indexed email prefix: ``{ id, email }``.

    The AQL's ``FIRST(p.email[* FILTER STARTS_WITH(...)])`` reduction picks
    one matching address per person, so ``email`` is a scalar ``str``.
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    email: str


class PersonFirstName(BaseModel):
    """Q-M2 non-indexed sort: ``{ id, first_name }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str


class PersonBrowser(BaseModel):
    """Q-M3 DISTINCT browserUsed: ``{ browser_used }``.

    DISTINCT collapses per-Person identity, so the row carries only the
    deduplicated string column (no ``id``).
    """

    model_config = ConfigDict(extra="forbid")

    browser_used: str


class PersonCount(BaseModel):
    """Q-A1 COUNT entity: ``{ count }``."""

    model_config = ConfigDict(extra="forbid")

    count: int


class PersonMaxCreationDate(BaseModel):
    """Q-A2 MAX(creationDate): ``{ max_creation_date }``.

    ``MAX`` over the ISO-string ``creationDate`` column returns the
    lexicographically greatest string, which is the latest instant.
    """

    model_config = ConfigDict(extra="forbid")

    max_creation_date: str


class PersonCountryCount(BaseModel):
    """Q-A3 persons-per-country: ``{ country_name, person_count }``."""

    model_config = ConfigDict(extra="forbid")

    country_name: str
    person_count: int


class PersonPostCount(BaseModel):
    """Q-A4 top-N persons by post count in range: ``{ person_id, post_count }``."""

    model_config = ConfigDict(extra="forbid")

    person_id: int
    post_count: int


class ForumMemberCount(BaseModel):
    """Q-A5 / Q-G6 forums with member count: ``{ id, title, member_count }``.

    Shared by the top-N forums-by-members probe (Q-A5) and the
    outer-join every-forum probe (Q-G6): both project the same three
    columns and only differ in ordering / LIMIT server-side.
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    title: str
    member_count: int


class TagUsage(BaseModel):
    """Q-A6 most-used tags across posts + comments: ``{ id, name, usage_count }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    name: str
    usage_count: int


class PersonFriendCount(BaseModel):
    """Q-A7 persons with more than N friends: ``{ id, first_name, last_name, friend_count }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str
    last_name: str
    friend_count: int


class PersonNeighbor(BaseModel):
    """Bare person identity: ``{ id, first_name, last_name }``.

    Shared by every set-operation probe whose rows are plain person
    identities: Q-T1 (INTERSECT common neighbours), Q-T2 (UNION of forum
    creators/likers), and Q-T3 (persons with no friends).
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str
    last_name: str


class ForumPostCount(BaseModel):
    """Q-G2 (IC-5) new-groups: ``{ forum_id, forum_title, post_count }``."""

    model_config = ConfigDict(extra="forbid")

    forum_id: int
    forum_title: str
    post_count: int


class ShortestPath(BaseModel):
    """Q-G3 shortest path: ``{ path_length, intermediate_ids }``.

    ``intermediate_ids`` is the LDBC integer-id list of vertices strictly
    between source and target (endpoints excluded by the AQL's
    ``SLICE``). Cross-engine equivalence asserts on ``path_length``.
    """

    model_config = ConfigDict(extra="forbid")

    path_length: int
    intermediate_ids: list[int]


class FriendMessage(BaseModel):
    """Q-G1 (IS-2) friends' recent messages: ``{ friend_id, content_id, content }``.

    ``content`` is coalesced ``"" -> null`` in the AQL (image-only posts),
    so the field is optional.
    """

    model_config = ConfigDict(extra="forbid")

    friend_id: int
    content_id: int
    content: str | None


class FriendOfFriendTag(BaseModel):
    """Q-G4 friends-of-friends sharing a tag: ``{ id, first_name, last_name, shared_tag }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str
    last_name: str
    shared_tag: str


class PlaceHierarchy(BaseModel):
    """Q-G5 recursive place hierarchy: ``{ id, name, type, depth }``."""

    model_config = ConfigDict(extra="forbid")

    id: int
    name: str
    type: str
    depth: int


class FriendEdge(BaseModel):
    """Q-G7 direct friends (1-hop KNOWS): ``{ id, first_name, last_name, friendship_date }``.

    ``friendship_date`` is the ``knows`` edge's ``creationDate`` (ISO string).
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    first_name: str
    last_name: str
    friendship_date: str


class PostCreatorTag(BaseModel):
    """Q-G8 posts with creator and tags: ``{ id, content, first_name, last_name, name }``.

    ``content`` is coalesced ``"" -> null`` (image-only posts), so optional.
    ``name`` is the tag name; the post fans out one row per tag.
    """

    model_config = ConfigDict(extra="forbid")

    id: int
    content: str | None
    first_name: str
    last_name: str
    name: str


class CommentReply(BaseModel):
    """Q-G9 comments replying to a post: ``{ comment_id, content, creation_date, first_name, last_name }``.

    ``content`` is coalesced ``"" -> null`` (empty comments), so optional.
    """

    model_config = ConfigDict(extra="forbid")

    comment_id: int
    content: str | None
    creation_date: str
    first_name: str
    last_name: str
