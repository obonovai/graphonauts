"""OrientDB async client implementation using the ``aioorient`` binary-protocol driver.

Wraps :class:`aioorient.Client` (server-level connection / database management)
and :class:`aioorient.Database` (database-scoped query execution) behind the
framework's :class:`graphonauts.base.client.BaseClientAsync` protocol.

Connection initialisation is split into two phases, mirroring the ArangoDB
adapter's two-phase shape:

1. ``connect()`` -- synchronous, stores configuration only. Required because
   the protocol declares ``connect`` as synchronous, but ``aioorient`` is
   async-only at every layer (the binary-protocol handshake is async).
2. ``aconnect()`` -- asynchronous. Opens the server-level
   :class:`aioorient.Client`, creates the target database via
   ``CREATE DATABASE ... PLOCAL GRAPH`` if it does not already exist,
   provisions the database-level admin ``OUser`` row (OrientDB 3.x leaves
   ``OUser`` empty after binary-protocol ``CREATE DATABASE``), then enters a
   database-scoped :class:`aioorient.Database` session that all subsequent
   queries reuse.

The async I/O methods (``aexecute``, ``afetch``, ``ascript``) lazily call
``aconnect()`` on first invocation, so callers that only invoked the
synchronous ``connect()`` still work.

This client serves two roles:

* **Bootstrap and DDL.** ``OrientDBLoader._abootstrap`` calls ``aconnect``
  to create the database and seed the admin user. ``_acreate_schema``
  follows up with one large ``ascript`` containing all class declarations,
  property declarations, and ``CREATE INDEX`` statements.
* **Verify counts.** ``commands/verify.py`` runs each ``VerifyQuery`` via
  ``afetch``; the ``count`` projection on every query yields the cardinality
  the harness compares against ``EXPECTED_COUNTS_SF1``.
"""

from typing import Any, ClassVar, Literal

from aioorient import AuthError, InvalidCredentials
from aioorient import Client as _AIOOrientClient
from aioorient import Database as _AIOOrientDatabase

from graphonauts.adapters.orientdb._admin_seed import aseed_admin_user


class OrientDBClient:
    """Async OrientDB client using the binary protocol via ``aioorient``.

    Conforms to :class:`graphonauts.base.client.BaseClientAsync` and
    additionally exposes :meth:`aconnect` (async initialisation) and
    :meth:`ascript` (multi-statement transactional script execution used by
    the loader's upfront DDL block).
    """

    api_style: ClassVar[Literal["async"]] = "async"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "localhost",
            "port": 2424,  # binary protocol (aioorient)
            "http_port": 2480,  # REST endpoint, used to seed the OUser admin record
            "root_user": "root",
            "root_password": "rootpw",
            "db_name": "graphonauts",
            "db_user": "admin",
            "db_password": "admin",
        }

        self.client: _AIOOrientClient | None = None
        self.db: _AIOOrientDatabase | None = None

    def connect(self) -> None:
        """No-op marker satisfying the synchronous-``connect`` contract.

        The aioorient handshake is async-only, so the actual connection
        happens in :meth:`aconnect`, which is invoked lazily on first I/O.
        """
        return None

    async def aconnect(self) -> None:
        """Open the server-level client, ensure the target database exists,
        and enter a database-scoped session.

        Idempotent: repeated calls are no-ops once :attr:`db` is set.
        """
        if self.db is not None:
            return

        # batch_pool_size defaults to 2 in aioorient; bump to 8 so the
        # loader's twenty-three concurrent edge writers (one per LDBC
        # canonical) don't queue more than 15 deep on the batch pool's
        # semaphore. Eight connections matches the query pool size used
        # by the parallel vertex INSERT path -- the two pools are
        # independent so verify and short interactive queries never starve.
        self.client = await _AIOOrientClient.connect(
            self.config["host"],
            self.config["port"],
            user=self.config["root_user"],
            password=self.config["root_password"],
            batch_pool_size=8,
        )

        db_name = self.config["db_name"]
        if not await self.client.database_exists(db_name):
            await self.client.create_database(db_name, db_type="graph", storage="plocal")
            # Fresh DB: OUser is guaranteed empty after binary-protocol
            # CREATE DATABASE, so seed before attempting to open.
            await aseed_admin_user(
                host=self.config["host"],
                http_port=self.config["http_port"],
                root_user=self.config["root_user"],
                root_password=self.config["root_password"],
                db_name=db_name,
                admin_user=self.config["db_user"],
                admin_password=self.config["db_password"],
            )

        db = self.client.database(
            db_name,
            user=self.config["db_user"],
            password=self.config["db_password"],
        )
        # Lazy seeding: try opening the db session directly; if OUser is
        # missing (or the admin row was never written), fall back to a
        # one-shot HTTP UPSERT and retry. Avoids the per-connect HTTP
        # round-trip in the common case where admin already exists.
        try:
            await db.__aenter__()
        except (InvalidCredentials, AuthError):
            await aseed_admin_user(
                host=self.config["host"],
                http_port=self.config["http_port"],
                root_user=self.config["root_user"],
                root_password=self.config["root_password"],
                db_name=db_name,
                admin_user=self.config["db_user"],
                admin_password=self.config["db_password"],
            )
            await db.__aenter__()
        self.db = db

    async def areconnect(self) -> None:
        """Close the existing connection and establish a new one."""
        await self.aclose()
        await self.aconnect()

    async def aexecute(self, query: str, params: dict[str, Any] | None = None) -> Any:
        """Execute a non-idempotent SQL statement (DDL, INSERT/UPDATE/DELETE).

        Routed through :meth:`aioorient.Database.command`, which is the
        single-page response path appropriate for DDL and side-effect-only
        statements.
        """
        if self.db is None:
            await self.aconnect()
        assert self.db is not None
        return await self.db.command(query, params=params)

    async def afetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Execute an idempotent query and return all rows as dictionaries.

        Each :class:`aioorient.OResult` is unpacked via its ``fields``
        attribute, which already contains the column-to-value mapping for
        projections and the property mapping for full vertex/edge records.
        Internal keys are dropped so the row shape matches the other engines:
        ``@``-prefixed record metadata (``@rid`` / ``@class``) and OrientDB's
        synthetic ``_$$$ORDER_BY_ALIAS$$$_N`` sort-key columns, which the engine
        injects when an ``ORDER BY`` references a field under a different
        projection alias.
        """
        if self.db is None:
            await self.aconnect()
        assert self.db is not None
        results = await self.db.query(query, params=params)
        return [{k: v for k, v in r.fields.items() if not k.startswith(("@", "_$"))} for r in results]

    async def ascript(self, statements: list[str], params: dict[str, Any] | None = None) -> Any:
        """Execute a multi-statement SQL script (e.g. ``BEGIN; ...; COMMIT;`` or
        a sequence of independent DDL statements).

        Joins ``statements`` with ``;\\n`` internally and dispatches via
        ``aioorient``'s :meth:`Database.script` method, which runs on the
        separate batch pool so long-running script execution does not stall
        short interactive queries on the query pool.
        """
        if self.db is None:
            await self.aconnect()
        assert self.db is not None
        script = ";\n".join(statements) + ";"
        return await self.db.script(script, language="sql", params=params)

    async def aclose(self) -> None:
        """Exit the database session and close the underlying server-level client."""
        if self.db is not None:
            await self.db.__aexit__(None, None, None)
            self.db = None
        if self.client is not None:
            await self.client.close()
            self.client = None
