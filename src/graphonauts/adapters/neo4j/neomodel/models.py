"""neomodel StructuredNode models for the Neo4j OGM adapter.

neomodel registers ``StructuredNode`` subclasses globally on import. Each
subclass binds the Neo4j label, declares its properties with typed
descriptors (``IntegerProperty``, ``StringProperty``, ...), and ships a
``nodes`` class attribute that exposes the OGM lookup API
(``Person.nodes.get(...)`` / ``Post.nodes.filter(...)``).

Field names match the graph's camelCase (``firstName`` / ``creationDate``)
because that's what the loader wrote to the property store; the canonical
snake_case projection happens at the ``queries.py`` boundary.

``creationDate`` uses ``DateTimeNeo4jFormatProperty`` and ``birthday`` uses
``DateProperty`` -- both hydrate the *native* Neo4j ``DateTime`` / ``Date``
values the loader stores (``datetime(row.creationDate)`` /
``date(row.birthday)``) into Python ``datetime`` / ``date`` objects, which
the cross-DB normaliser folds onto epoch-milliseconds. This is what lets the
reconciled Q-S1 point lookup and Q-S3 range scan run through the NodeSet API
rather than raw Cypher.

``unique_index=True`` on ``uid`` mirrors the ``CREATE CONSTRAINT`` the load
step created; neomodel honours it for lookups without re-issuing the DDL.
neomodel reserves the Python attribute name ``id`` for its internal
node-identity bookkeeping, so every model exposes ``uid`` in Python while
reading/writing the on-disk ``id`` column via ``db_property="id"``; the
callables re-project ``uid`` back to ``id`` for cross-DB equivalence.

neomodel ships a partial ``py.typed`` marker that exports fewer symbols than
the runtime package; the import-level ``# type: ignore`` is the documented
workaround for declarative OGM classes.
"""

from neomodel import (  # type: ignore[attr-defined]
    ArrayProperty,
    DateProperty,
    DateTimeNeo4jFormatProperty,
    IntegerProperty,
    StringProperty,
    StructuredNode,
)


class Person(StructuredNode):
    """Person vertex via neomodel."""

    uid = IntegerProperty(db_property="id", unique_index=True, required=True)
    firstName = StringProperty()
    lastName = StringProperty()
    birthday = DateProperty()
    creationDate = DateTimeNeo4jFormatProperty()
    locationIP = StringProperty()
    browserUsed = StringProperty()
    email = ArrayProperty(StringProperty())


class Post(StructuredNode):
    """Post vertex via neomodel; drives the reconciled Q-S3 range scan."""

    uid = IntegerProperty(db_property="id", unique_index=True, required=True)
    content = StringProperty()
    creationDate = DateTimeNeo4jFormatProperty()


class Comment(StructuredNode):
    """Comment vertex via neomodel (schema map; traversals route through raw Cypher)."""

    uid = IntegerProperty(db_property="id", unique_index=True, required=True)
    content = StringProperty()
    creationDate = DateTimeNeo4jFormatProperty()


class Forum(StructuredNode):
    """Forum vertex via neomodel (schema map)."""

    uid = IntegerProperty(db_property="id", unique_index=True, required=True)
    title = StringProperty()
    creationDate = DateTimeNeo4jFormatProperty()


class Tag(StructuredNode):
    """Tag vertex via neomodel (schema map)."""

    uid = IntegerProperty(db_property="id", unique_index=True, required=True)
    name = StringProperty()


class Place(StructuredNode):
    """Place vertex via neomodel (schema map)."""

    uid = IntegerProperty(db_property="id", unique_index=True, required=True)
    name = StringProperty()
    type = StringProperty()
