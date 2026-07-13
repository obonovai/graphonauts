"""Typer entry point for the ``graphonauts`` CLI.

Commands: ``load`` and ``verify`` ingest and validate the LDBC SNB SF1 data;
``benchmark`` measures one ``(db, client, query, mode)`` tuple; ``summarize``
aggregates the persisted timings into cross-DB comparison tables; ``capture``
persists the actual rows a query returns and ``compare`` checks two engines
returned the same data.

Usage::

    uv run graphonauts load postgres
    uv run graphonauts verify postgres
    uv run graphonauts benchmark postgres --query Q-S1 --mode server --runs 5
    uv run graphonauts benchmark neo4j --client neo4j_async --query Q-S1 --mode client --runs 50
    uv run graphonauts summarize --mode server
    uv run graphonauts capture postgres --query Q-S1
    uv run graphonauts compare postgres neo4j
"""

import typer

from graphonauts.commands.benchmark import benchmark
from graphonauts.commands.capture import capture
from graphonauts.commands.compare import compare
from graphonauts.commands.load import load
from graphonauts.commands.summarize import summarize
from graphonauts.commands.verify import verify

app = typer.Typer(
    name="graphonauts",
    help="Graph database benchmarking framework on the LDBC SNB Interactive workload.",
    no_args_is_help=True,
    add_completion=False,
)

app.command("load")(load)
app.command("verify")(verify)
app.command("benchmark")(benchmark)
app.command("summarize")(summarize)
app.command("capture")(capture)
app.command("compare")(compare)


if __name__ == "__main__":
    app()
