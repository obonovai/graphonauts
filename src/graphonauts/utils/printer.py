"""Unified terminal output styling for the Graphonauts framework, built on rich.

All user-facing output goes through this module so that headers, progress
indicators, key-value pairs, tables, and warnings share a single visual
language. Internally backed by a single ``rich.console.Console`` instance.

The function-level API (rather than a class) is intentional: output formatting
is stateless. ``rich`` does the heavy lifting (colours, alignment, terminal
detection), this module simply gives the rest of the framework a small set of
verbs (``header``, ``info``, ``task_start``/``task_done``, ``key_value``,
``table``) tuned to benchmark-CLI use.

Usage::

    from graphonauts.utils import printer

    printer.header("Loading LDBC SNB SF1 into postgres")
    printer.task_start("Creating schema")
    ...
    printer.task_done("Creating schema")
"""

from collections.abc import Sequence
from typing import Any, Literal

from rich.console import Console
from rich.table import Table

JustifyMethod = Literal["default", "left", "center", "right", "full"]

_console = Console()


def header(text: str) -> None:
    """Print a top-level command header (bold, with leading marker)."""
    _console.print(f"[bold cyan]>>[/bold cyan] [bold]{text}[/bold]")


def subheader(text: str) -> None:
    """Print a section title between thin rules."""
    _console.print()
    _console.rule(f"[bold]{text}[/bold]", style="cyan")
    _console.print()


def info(text: str) -> None:
    """Print an indented informational line."""
    _console.print(f"   {text}")


def warning(text: str) -> None:
    """Print a warning line in yellow."""
    _console.print(f"  [yellow][![/yellow] {text}")


def error(text: str) -> None:
    """Print an error line in red."""
    _console.print(f"  [red][x][/red] {text}")


def key_value(key: str, value: Any, fmt: str = "") -> None:
    """Print an indented key-value pair."""
    formatted = f"{value:{fmt}}" if fmt else str(value)
    _console.print(f"   [dim]{key + ':':<10}[/dim] {formatted}")


def task_start(label: str) -> None:
    """Print an in-progress task indicator."""
    _console.print(f"[ ] {label}...", end="\r", soft_wrap=False)


def task_done(label: str, detail: str | None = None) -> None:
    """Overwrite the in-progress indicator with a completed marker."""
    suffix = f" [dim]({detail})[/dim]" if detail else ""
    _console.print(f"[green][[bold]✓[/bold]][/green] {label}{suffix}")


def table(
    headers: Sequence[str],
    rows: Sequence[Sequence[str]],
    alignments: Sequence[str] | None = None,
) -> None:
    """Print a formatted table.

    Args:
        headers: Column header strings.
        rows: Sequence of rows; each row is a sequence of cell strings.
        alignments: Optional per-column alignment markers ('<' or '>'); '<' means
            left-aligned, '>' means right-aligned. Defaults to all left-aligned.
    """
    if alignments is None:
        alignments = ["<"] * len(headers)
    just_map: dict[str, JustifyMethod] = {"<": "left", ">": "right"}

    rich_table = Table(show_header=True, header_style="bold", box=None, pad_edge=False)
    for h, align in zip(headers, alignments, strict=True):
        rich_table.add_column(h, justify=just_map.get(align, "left"))
    for row in rows:
        rich_table.add_row(*row)
    _console.print(rich_table)


def blank() -> None:
    """Print an empty line."""
    _console.print()
