"""gqlalchemy ``Node`` models documenting the loaded Memgraph labels.

This module is declarative schema DOCUMENTATION only. Unlike the sibling
OGMs in other adapters, it is never imported at runtime: ``queries.py``
issues raw Cypher and drives the ``QueryBuilder`` with plain label strings,
so nothing here is loaded or hydrated during a benchmark run. The models
exist to spell out, in one place, the Memgraph label set and the properties
the loader wrote -- a human-readable schema map, not an active mapping layer.

Each subclass names a Memgraph label (the class name) and declares the
properties the loader wrote to the store, in the same camelCase the graph
uses (``firstName`` / ``creationDate``); the canonical snake_case projection
happens at the ``queries.py`` boundary. ``queries.py`` drives its single-label
``Person`` projections through the ``QueryBuilder`` (using label strings so
the chain stays robust) and routes multi-hop / aggregate shapes through
``Memgraph.execute_and_fetch``; these declarations document the full mapped
entity set regardless of which path a given query takes.

Temporal properties are typed ``Any`` because the loader stores them as
native Memgraph ``Date`` / ``DateTime`` values (not strings or ints), and
these models are declarative schema rather than a hydration target.
"""

from typing import Any

from gqlalchemy import Node


class Person(Node):  # type: ignore[misc]
    """Memgraph Person vertex via gqlalchemy."""

    id: int
    firstName: str | None = None
    lastName: str | None = None
    birthday: Any = None
    creationDate: Any = None
    locationIP: str | None = None
    browserUsed: str | None = None
    email: list[str] | None = None


class Post(Node):  # type: ignore[misc]
    """Memgraph Post vertex via gqlalchemy."""

    id: int
    content: str | None = None
    creationDate: Any = None


class Comment(Node):  # type: ignore[misc]
    """Memgraph Comment vertex via gqlalchemy."""

    id: int
    content: str | None = None
    creationDate: Any = None


class Forum(Node):  # type: ignore[misc]
    """Memgraph Forum vertex via gqlalchemy."""

    id: int
    title: str | None = None
    creationDate: Any = None


class Tag(Node):  # type: ignore[misc]
    """Memgraph Tag vertex via gqlalchemy."""

    id: int
    name: str | None = None


class Place(Node):  # type: ignore[misc]
    """Memgraph Place vertex via gqlalchemy."""

    id: int
    name: str | None = None
    type: str | None = None
