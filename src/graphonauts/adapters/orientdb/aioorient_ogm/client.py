"""OrientDB OGM client -- raw aioorient client + a Graph facade.

Subclasses the raw ``OrientDBClient`` and extends its lazy-connect
shape: after the underlying :class:`aioorient.Database` session
enters, this client also enters a :class:`aioorient.ogm.Graph` bound
to the declarative ``Node`` base in ``models.py``. The graph attribute
is what the per-query callables route through to get typed
hydration.

Discovery from ``commands/_common.get_client`` finds the *Client class
ending in "Client" in this module. The parent import uses an
underscore alias so the parent's ``OrientDBClient`` does not collide
with the subclass.

No new ``api_style`` declaration -- inherited as ``"async"`` from the
parent.
"""

from typing import Any

from aioorient.ogm import Graph

from graphonauts.adapters.orientdb.aioorient.client import OrientDBClient as _RawOrientDBClient
from graphonauts.adapters.orientdb.aioorient_ogm.models import Node


class OrientDBOGMClient(_RawOrientDBClient):
    """aioorient binary client with an OGM Graph facade attached."""

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        super().__init__(config)
        self.graph: Graph | None = None

    async def aconnect(self) -> None:
        """Open the raw database session, then bind a Graph on top."""
        await super().aconnect()
        if self.graph is None and self.db is not None:
            graph = Graph(self.db, bases=[Node])
            await graph.__aenter__()
            self.graph = graph

    async def aclose(self) -> None:
        """Exit the Graph context before tearing down the database."""
        if self.graph is not None:
            await self.graph.__aexit__(None, None, None)
            self.graph = None
        await super().aclose()
