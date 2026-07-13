"""CLI command implementations and the database registry.

Each subcommand is a separate module exposing a ``typer`` callback. The
``DB_MODULES`` map directs the dynamic import machinery in ``_common.py`` to
the right adapter package per database.

Commands: ``load``, ``verify``, ``benchmark`` (per ``(db, client, query, mode)``
tuple), ``summarize`` (cross-DB aggregation of persisted results), ``capture``
(persist query result rows), and ``compare`` (cross-DB row-equivalence checks).
New databases register as a single ``DB_MODULES`` entry.
"""

from pathlib import Path

PROJECT_ROOT: Path = Path(__file__).resolve().parents[3]
"""Repository root (where ``pyproject.toml`` lives). Used to resolve relative paths."""

RESULTS_PATH: Path = PROJECT_ROOT / "results"
"""Single root every command writes under, one subfolder per command:
``load/`` ``verify/`` ``benchmark/`` ``summary/`` ``capture/`` ``compare/``. Each is then
keyed by db/client/query/mode as applicable and a ``YYYY-MM-DD_HH-MM-SS`` timestamp dir.
Timing/memory metrics (``benchmark``) and captured rows (``capture``) live side by side
here so there is one place to look for anything the tool emits."""

# Registry of the 8 supported databases (postgres + 7 graph engines). Adding a
# database is a single entry here; the discovery layer in _common.py keys off it.
DB_MODULES: dict[str, str] = {
    "postgres": "graphonauts.adapters.postgres",
    "neo4j": "graphonauts.adapters.neo4j",
    "memgraph": "graphonauts.adapters.memgraph",
    "arangodb": "graphonauts.adapters.arangodb",
    "dgraph": "graphonauts.adapters.dgraph",
    "orientdb": "graphonauts.adapters.orientdb",
    "nebulagraph": "graphonauts.adapters.nebulagraph",
    "gremlin": "graphonauts.adapters.gremlin",
}
