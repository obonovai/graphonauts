"""Sync OrientDB client over pyorientdb's binary protocol.

pyorientdb exposes a single ``OrientDB`` class that combines server
control and database access. Construction is cheap (no network);
``connect()`` performs the server-level authenticate handshake and
``db_open()`` enters the target database session. Queries flow
through ``query`` / ``command``; results are returned as a list of
``OrientRecord`` instances which expose their fields through an
``oRecordData`` dict.

OrientDB's binary protocol does support named ``:param`` placeholders
in SQL, but pyorientdb's high-level surface does not expose
parameter binding -- the SQL string has to carry the literal value.
The per-query callable inlines the int param into the SQL with a
type-safe ``int()`` coercion to avoid SQL-injection on the
``person_id`` field.

Records returned from ``query`` have an ``oRecordData`` dict whose
keys include the database column names plus a few RID/metadata
fields prefixed by ``rid``/``version``; ``fetch`` strips those so
cross-DB result equivalence sees the same shape as the binary
``aioorient`` adapter's row dicts.
"""

from datetime import UTC, datetime
from typing import Any, ClassVar, Literal

import pyorientdb


def to_utc(value: Any) -> Any:
    """Re-anchor a pyorientdb-decoded naive datetime to UTC.

    pyorientdb materialises a native ``DATETIME`` / ``DATE`` by calling the
    driver's local-time constructor, so a UTC instant comes back as a
    timezone-naive datetime shifted by the host's offset (e.g. a stored
    ``15:32:10Z`` arrives as ``16:32:10`` on a ``+01:00`` host). Treating the
    naive value as system-local and converting to UTC exactly inverts that
    decode -- Python's ``astimezone`` consults the historical timezone database,
    so it stays correct across DST boundaries. The binary ``aioorient`` driver
    already returns UTC-aware datetimes and needs no such fix; this is a
    pyorientdb-specific decode quirk. Non-datetime values pass through unchanged.
    """
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.astimezone(UTC)
    return value


class PyOrientDBClient:
    """Sync OrientDB client over pyorientdb's binary protocol."""

    api_style: ClassVar[Literal["sync"]] = "sync"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {
            "host": "localhost",
            "port": 2424,
            "root_user": "root",
            "root_password": "rootpw",
            "db_name": "graphonauts",
            "db_user": "admin",
            "db_password": "admin",
        }
        self._client: Any = None
        self._db_opened: bool = False

    def connect(self) -> None:
        """Open the server-level connection and the database session."""
        self._client = pyorientdb.OrientDB(self.config["host"], self.config["port"])
        self._client.connect(self.config["root_user"], self.config["root_password"])
        self._client.db_open(
            self.config["db_name"],
            self.config["db_user"],
            self.config["db_password"],
        )
        self._db_opened = True

    def reconnect(self) -> None:
        self.close()
        self.connect()

    def execute(self, query: str, params: dict[str, Any] | None = None) -> Any:  # noqa: ARG002
        """Run a non-idempotent SQL statement (DDL / mutation).

        The pyorientdb ``query`` method handles both reads and
        side-effect statements; ``execute`` and ``fetch`` differ
        only in whether the caller consumes the returned records.

        ``params`` is part of the ``BaseClientSync`` protocol but
        pyorientdb's high-level surface does not accept parameter
        binding; callers must inline literals into the SQL string
        themselves (see ``queries.py::_q_s1``). The argument is kept
        for protocol conformance and ignored at runtime.
        """
        if not self._db_opened:
            self.connect()
        return self._client.command(query)

    def fetch(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:  # noqa: ARG002
        """Run a SELECT-style SQL statement and return rows as dicts.

        ``OrientRecord.oRecordData`` carries the column-to-value
        mapping plus a few @-prefixed metadata fields and OrientDB's
        synthetic ``_$$$ORDER_BY_ALIAS$$$_N`` sort-key columns; both are
        dropped to match the cross-DB row shape. ``params`` is unused --
        see :meth:`execute` for the rationale.
        """
        if not self._db_opened:
            self.connect()
        records = self._client.query(query)
        return [
            {k: to_utc(v) for k, v in record.oRecordData.items() if not k.startswith(("@", "_$"))}
            for record in records
        ]

    def close(self) -> None:
        if self._client is not None and self._db_opened:
            try:
                self._client.db_close()
            except Exception:
                # Driver raises on already-closed sockets; the timer
                # path doesn't care about close failures since the
                # measurement has already landed.
                pass
        self._client = None
        self._db_opened = False
