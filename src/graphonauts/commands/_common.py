"""Shared helpers for CLI command implementations.

Centralises:
- Dynamic adapter module loading (so adding a new database is a single registry
  entry, not a code change in every command).
- Client / loader discovery by naming convention.
- Datestamp generation for result directory names.
"""

import importlib
from datetime import datetime
from typing import Any

import typer

from graphonauts.base.config import DatabaseConfig
from graphonauts.commands import DB_MODULES


def load_adapter(db_name: str) -> Any:
    """Dynamically import an adapter module by registered name.

    Returns:
        The adapter package's top-level module, expected to expose ``config``.

    Raises:
        typer.BadParameter: ``db_name`` is unknown.
    """
    if db_name not in DB_MODULES:
        raise typer.BadParameter(f"Unknown database: {db_name}. Available: {', '.join(DB_MODULES)}")
    return importlib.import_module(DB_MODULES[db_name])


def get_config(db_name: str) -> DatabaseConfig:
    """Return the ``config: DatabaseConfig`` exposed by the adapter package."""
    return load_adapter(db_name).config  # type: ignore[no-any-return]


def get_client(db_name: str, client_name: str | None = None) -> Any:
    """Locate and instantiate a ``*Client`` class for the requested adapter.

    Looks up the slug in the adapter package's ``CLIENTS`` registry (falling
    back to ``DEFAULT_CLIENT`` if ``client_name`` is None), imports the named
    client module, and returns an instance of the single ``*Client``-suffixed
    class it exposes. ``load`` / ``verify`` call with ``client_name=None`` and
    get the per-DB default; ``benchmark`` dispatch passes the explicit slug from
    the ``--client`` CLI flag.

    Raises:
        typer.BadParameter: ``client_name`` is not a registered slug.
        typer.Exit: the resolved module has no class matching the naming
            convention.
    """
    adapter = load_adapter(db_name)
    slug = client_name or adapter.DEFAULT_CLIENT
    clients: dict[str, str] = adapter.CLIENTS
    if slug not in clients:
        raise typer.BadParameter(f"Unknown client '{slug}' for {db_name}. Available: {', '.join(sorted(clients))}")
    client_mod = importlib.import_module(clients[slug])
    for name in dir(client_mod):
        obj = getattr(client_mod, name)
        if isinstance(obj, type) and name.endswith("Client") and not name.startswith("Base"):
            return obj()
    raise typer.Exit(code=1)


def get_loader(db_name: str, client: Any) -> Any:
    """Locate and instantiate the ``Loader`` class in ``<adapter>.load``.

    Convention: a class whose name ends with ``"Loader"`` and is not
    ``BaseLoader``. Constructor takes the client as its sole argument.
    """
    load_mod = importlib.import_module(f"{DB_MODULES[db_name]}.load")
    for name in dir(load_mod):
        obj = getattr(load_mod, name)
        if isinstance(obj, type) and name.endswith("Loader") and not name.startswith("Base"):
            return obj(client)
    raise typer.Exit(code=1)


def get_verify_queries(db_name: str) -> list[Any]:
    """Return the ``VERIFY_QUERIES`` list from ``<adapter>.verify``."""
    verify_mod = importlib.import_module(f"{DB_MODULES[db_name]}.verify")
    return verify_mod.VERIFY_QUERIES  # type: ignore[no-any-return]


def get_queries(db_name: str, client_name: str | None = None) -> dict[str, Any]:
    """Return the ``QUERIES`` dict from ``<adapter>.<slug>.queries``.

    Mirrors ``get_client`` for discovery: the slug controls which native-syntax
    bindings answer (raw vs OGM tiers may translate Q-S1 differently). Falls
    back to ``DEFAULT_CLIENT`` when ``client_name`` is None.
    """
    adapter = load_adapter(db_name)
    slug = client_name or adapter.DEFAULT_CLIENT
    clients: dict[str, str] = adapter.CLIENTS
    if slug not in clients:
        raise typer.BadParameter(f"Unknown client '{slug}' for {db_name}. Available: {', '.join(sorted(clients))}")
    # ``CLIENTS`` maps slug -> ``...<slug>.client``; queries.py lives alongside
    # client.py in the same subpackage, so swap the trailing module name.
    queries_module_path = clients[slug].rsplit(".", 1)[0] + ".queries"
    queries_mod = importlib.import_module(queries_module_path)
    return queries_mod.QUERIES  # type: ignore[no-any-return]


def get_server_timer(db_name: str) -> Any:
    """Locate and instantiate the ``*ServerTimer`` class in ``<adapter>.server_timer``.

    Per-DB (not per-client): the engine-level timing mechanism is the same
    regardless of which Python driver issued the query (OGM tiers sit atop
    the raw driver and surface the same response object). Convention: a class
    whose name ends with ``"ServerTimer"`` and is not a base class.
    """
    timer_mod = importlib.import_module(f"{DB_MODULES[db_name]}.server_timer")
    for name in dir(timer_mod):
        obj = getattr(timer_mod, name)
        if isinstance(obj, type) and name.endswith("ServerTimer") and not name.startswith("Base"):
            return obj()
    raise typer.Exit(code=1)


def timestamp() -> str:
    """Return ``YYYY-MM-DD_HH-MM-SS`` for filesystem-safe result dirs."""
    return datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
