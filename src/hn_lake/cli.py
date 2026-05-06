"""Typer CLI."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated

import typer
from rich.console import Console

from hn_lake.bronze import land_bronze
from hn_lake.config import get_settings
from hn_lake.gold import build_gold
from hn_lake.silver import bronze_to_silver

app = typer.Typer(
    name="hn-lake",
    help="HN Bronze/Silver/Gold data lake.",
    no_args_is_help=True,
    add_completion=False,
)
console = Console()


@app.command()
def bronze() -> None:
    """Pull current HN top-N stories into the Bronze layer."""
    s = get_settings()
    out = land_bronze(s.bronze_dir, s.hn_base_url, s.hn_top_stories_limit)
    console.print(f"[green]bronze -> {out}[/]")


@app.command()
def silver() -> None:
    """Promote every Bronze JSON into Silver Parquet."""
    s = get_settings()
    n = bronze_to_silver(s.bronze_dir, s.silver_dir)
    console.print(f"[green]silver: {n} rows[/]")


@app.command()
def gold() -> None:
    """Build Gold marts from Silver."""
    s = get_settings()
    paths = build_gold(s.silver_dir, s.gold_dir)
    for name, path in paths.items():
        console.print(f"[green]{name}[/]: {path}")


@app.command(name="all")
def cmd_all() -> None:
    """Run bronze + silver + gold sequentially."""
    bronze()
    silver()
    gold()


@app.command()
def backfill(
    days: Annotated[int, typer.Option(min=1, max=30, help="Days to walk back from today")] = 7,
) -> None:
    """Re-run silver + gold using all bronze files modified in the last N days."""
    s = get_settings()
    cutoff = datetime.now(tz=UTC) - timedelta(days=days)
    console.print(f"[cyan]backfill: silver+gold for files modified after {cutoff.isoformat()}[/]")
    bronze_to_silver(s.bronze_dir, s.silver_dir)
    build_gold(s.silver_dir, s.gold_dir)


if __name__ == "__main__":
    app()
