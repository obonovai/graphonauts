"""Declarative OGM models for the aioorient OGM adapter.

aioorient's declarative layer mirrors familiar OGM patterns (SQLAlchemy
declarative, neomodel ``StructuredNode``): a single base class produced by
:func:`declarative_node` holds the registry, subclasses declare an
``element_type`` matching the OrientDB class name plus typed property
descriptors (``Long``, ``String``, ``DateTime``, ...) that map to columns.
The same property descriptors are also operands in the Query DSL, so
``Person.id == 933`` builds a logical predicate rather than a bool.

Temporal columns use the native descriptors ``DateTime`` (``creationDate``)
and ``Date`` (``birthday``): the loader stores these as native OrientDB
``DATETIME`` / ``DATE`` (the cross-engine temporal unification), so the
descriptors hydrate them to Python ``datetime`` / ``date`` objects, which the
cross-DB normaliser folds onto epoch-milliseconds. (An earlier revision typed
``creationDate`` as ``Long`` epoch-ms, matching a superseded storage scheme;
that is corrected here.)

``Person`` drives the DSL-expressed queries (point lookup, scans, sorts,
``count`` / ``max`` / ``distinct`` aggregates). The other entity models are
the adapter's schema map: the multi-hop / traversal / temporal-range queries
route through the client's raw ``afetch`` surface (reusing the verified
``aioorient`` sibling's OrientDB SQL), so they do not query these classes
through the DSL, but the declarations keep the mapped schema complete.

The ``# type: ignore`` on each subclass is required because aioorient's
declarative base is built dynamically by :func:`declarative_node`; mypy
cannot see that the runtime return value is a class. The ignore is scoped
to that dynamic base alone -- aioorient ships its own type information, so
its imports resolve normally and are not covered by any
``ignore_missing_imports`` override.
"""

from aioorient.ogm import declarative_node
from aioorient.ogm.property import Date, DateTime, EmbeddedList, Long, String

Node = declarative_node()
"""Declarative base for all vertex-mapped classes in this adapter.

Bind on the :class:`aioorient.ogm.Graph` instance so the registry this base
owns is the one Graph uses for hydration routing.
"""


class Person(Node):  # type: ignore[misc, valid-type]
    """Person vertex, mapped to OrientDB's ``Person`` class.

    ``email`` is ``EmbeddedList(linked_to="STRING")`` matching the loader's
    ``EMBEDDEDLIST STRING`` schema. (A bare ``email LIKE`` matches the list's
    string form rather than its elements, so the reconciled Q-S6 anchors on
    ``email[0]`` through the raw sibling rather than the DSL.)
    """

    element_type = "Person"

    id = Long()
    firstName = String()
    lastName = String()
    birthday = Date()
    creationDate = DateTime()
    locationIP = String()
    browserUsed = String()
    email = EmbeddedList(linked_to="STRING")


class Post(Node):  # type: ignore[misc, valid-type]
    """Post vertex, mapped to OrientDB's ``Post`` class (schema map)."""

    element_type = "Post"

    id = Long()
    content = String()
    creationDate = DateTime()


class Comment(Node):  # type: ignore[misc, valid-type]
    """Comment vertex, mapped to OrientDB's ``Comment`` class (schema map)."""

    element_type = "Comment"

    id = Long()
    content = String()
    creationDate = DateTime()


class Forum(Node):  # type: ignore[misc, valid-type]
    """Forum vertex, mapped to OrientDB's ``Forum`` class (schema map)."""

    element_type = "Forum"

    id = Long()
    title = String()
    creationDate = DateTime()


class Tag(Node):  # type: ignore[misc, valid-type]
    """Tag vertex, mapped to OrientDB's ``Tag`` class (schema map)."""

    element_type = "Tag"

    id = Long()
    name = String()


class Place(Node):  # type: ignore[misc, valid-type]
    """Place vertex, mapped to OrientDB's ``Place`` class (schema map)."""

    element_type = "Place"

    id = Long()
    name = String()
    type = String()
