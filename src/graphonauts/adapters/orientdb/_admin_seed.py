"""Shared helper for seeding the database-level ``OUser`` admin record.

OrientDB 3.x's binary-protocol ``CREATE DATABASE`` leaves ``OUser`` empty
(only ``ORole`` receives the default ``admin``/``reader``/``writer`` entries).
Any subsequent binary-protocol session that tries to authenticate with a
database user therefore fails with ``InvalidCredentials``.

This helper inserts the admin ``OUser`` row via the HTTP REST ``/command``
endpoint, which accepts **server-level** root credentials and runs SQL on
any database without needing a db-user. Used by the ``aioorient``-based
``OrientDBClient.aconnect`` path. The ``aiohttp_rest`` adapter assumes the
database is already seeded by the load step and does not bootstrap it.

The stdlib ``urllib.request`` is used so the helper does not pull in
``aiohttp`` as a transitive dependency of the binary-protocol client.
"""

import asyncio
import json
import urllib.request
from base64 import b64encode


async def aseed_admin_user(
    *,
    host: str,
    http_port: int,
    root_user: str,
    root_password: str,
    db_name: str,
    admin_user: str,
    admin_password: str,
) -> None:
    """Insert the database-level admin ``OUser`` row via the HTTP REST endpoint.

    Args:
        host: OrientDB hostname.
        http_port: REST endpoint port (typically 2480).
        root_user: Server-level root username.
        root_password: Server-level root password.
        db_name: Target database name.
        admin_user: Admin username to create in the database's ``OUser`` class.
        admin_password: Admin password to set on the new user.
    """
    # UPSERT rather than INSERT so this helper is safe to call on every
    # aconnect: it creates the admin row if missing, and is a no-op-style
    # update if the row already exists. OrientDB requires a UNIQUE index
    # on the WHERE column for UPSERT; OUser.name already has one.
    sql = (
        "UPDATE OUser SET "
        f"password = '{admin_password}', "
        "status = 'ACTIVE', "
        "roles = (SELECT FROM ORole WHERE name = 'admin') "
        f"UPSERT WHERE name = '{admin_user}'"
    )
    auth = b64encode(f"{root_user}:{root_password}".encode()).decode()
    body = json.dumps({"command": sql}).encode()
    url = f"http://{host}:{http_port}/command/{db_name}/sql"
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Basic {auth}",
            "Content-Type": "application/json",
        },
    )

    def _post() -> None:
        # urlopen raises HTTPError on non-2xx; let it propagate so a failed
        # provision surfaces immediately instead of cascading into an opaque
        # InvalidCredentials on the next session open.
        with urllib.request.urlopen(req, timeout=10):
            pass

    await asyncio.to_thread(_post)
