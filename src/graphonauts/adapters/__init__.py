"""Per-database adapter packages.

Each adapter package conforms to:

- ``__init__.py`` -- exposes ``config: DatabaseConfig``.
- ``client.py`` -- a class ending in ``Client`` matching ``BaseClientAsync`` or
  ``BaseClientSync`` from ``graphonauts.base.client``.
- ``load.py`` -- a class ending in ``Loader`` with an async ``aload()`` method.
- ``verify.py`` -- a ``VERIFY_QUERIES: list[VerifyQuery]`` for the post-load
  count check.
- ``_shared/schema.py`` -- DDL + index list with rationale (load-time, not
  per-query).

The eight adapter packages are ``postgres`` (relational baseline) plus seven
graph engines -- ``neo4j``, ``memgraph``, ``arangodb``, ``dgraph``, ``orientdb``,
``nebulagraph``, and ``gremlin`` (load-only) -- each exposing one or more
per-driver client subpackages (19 in total). See docs/architecture.md.
"""
