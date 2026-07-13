"""ArangoDB pydantic-OGM client -- thin subclass of the raw async client.

The connection logic, AQL execution surface, and protocol-conforming
methods are reused unchanged from
``graphonauts.adapters.arangodb.python_arango_async.client.ArangoDBClient``.
The differentiator vs the raw adapter is what each Q-* callable does
inside ``queries.py``: it runs AQL through ``client.db.aql.execute``
just like the raw path, then funnels every returned document through a
``pydantic.BaseModel`` so the runner sees validated, dict-dumped rows.

The import alias hides the parent class from
``commands/_common.get_client`` (which discovers the *Client class in a
module by attribute name): ``_RawArangoDBClient`` does not end with
``Client``, so discovery picks only ``ArangoDBPydanticClient`` from
this module.

No new ``api_style`` declaration is needed -- the parent's
``ClassVar[Literal["async"]] = "async"`` is inherited.
"""

from graphonauts.adapters.arangodb.python_arango_async.client import ArangoDBClient as _RawArangoDBClient


class ArangoDBPydanticClient(_RawArangoDBClient):
    """ArangoDB async client whose canonical queries hydrate pydantic models.

    The class is a thin subclass with no overrides; the OGM behaviour
    lives in the per-query callables under ``queries.py``. Keeping the
    subclass empty means the only differential measurement vs the raw
    adapter is the validation step itself.
    """
