"""Sync Memgraph OGM client over gqlalchemy.

gqlalchemy bundles its own ``Memgraph`` driver class that wraps
pymgclient. ``execute_and_fetch`` and the QueryBuilder chain
(``match().node().where().return_().execute()``) are the two
read-side entry points; both go through the same underlying
mgclient connection.

This client exposes the gqlalchemy ``Memgraph`` instance on
``self.db`` so per-query OGM callables can route through the
QueryBuilder. ``fetch`` issues raw Cypher via
``execute_and_fetch`` for the protocol-conforming string path,
which the runner uses when a ``QUERIES`` entry is a plain string.
Every ``QUERIES`` entry in this adapter is a callable (QueryBuilder
chains or raw-Cypher fallbacks), so the string path is a protocol
convenience rather than a path the catalog exercises.

The import alias hides gqlalchemy's ``Memgraph`` class behind a
private name so ``commands/_common.get_client`` does not also
discover it via the ``*Client`` naming convention -- gqlalchemy's
``Memgraph`` doesn't end with ``Client`` so it's safe to import
verbatim, but the project's adapter clients use ``_Foo`` aliasing
uniformly to keep the discovery scan predictable.
"""

from typing import Any, ClassVar, Literal

from gqlalchemy import Memgraph as _GqlMemgraph


class MemgraphGqlAlchemyClient:
    """Sync Memgraph OGM client over gqlalchemy."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "127.0.0.1",
            "port": 7688,
        }
        self.db: _GqlMemgraph | None = None

    def connect(self) -> None:
        self.db = _GqlMemgraph(host=self.config["host"], port=self.config["port"])

    def reconnect(self) -> None:
        self.close()
        self.connect()

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:  # noqa: ARG002
        """Run a Cypher statement and discard the result.

        gqlalchemy's ``execute`` does not accept a params dict on its
        public surface; the QueryBuilder chain is the parameterised
        path. The ``params`` argument is part of ``BaseClientSync``
        protocol conformance and is kept for symmetry; OGM callables
        in ``queries.py`` are how this adapter exercises parameter
        binding in practice.
        """
        if self.db is None:
            self.connect()
        assert self.db is not None
        self.db.execute(query)

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:  # noqa: ARG002
        """Run a Cypher query string and return the rows.

        ``params`` is unused for the same reason as :meth:`execute` --
        OGM callables are the parameterised path.
        """
        if self.db is None:
            self.connect()
        assert self.db is not None
        return list(self.db.execute_and_fetch(query))

    def close(self) -> None:
        # gqlalchemy's Memgraph has no explicit close; mgclient's
        # connection lives inside its instance and gets cleaned up on
        # GC. Drop the reference so the connection releases promptly.
        self.db = None
