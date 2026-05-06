"""Tests for the Silver and Gold layers."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from hn_lake.gold import build_gold
from hn_lake.silver import bronze_to_silver
from hn_lake.silver.transform import _domain


def test_domain_strips_www_and_lowers() -> None:
    assert _domain("https://www.duckdb.org/blog/v1.1") == "duckdb.org"


def test_domain_returns_none_for_no_url() -> None:
    assert _domain(None) is None
    assert _domain("") is None


def _write_bronze_file(bronze_dir: Path, dt: str, hour: str, items: list[dict]) -> None:
    target = bronze_dir / f"dt={dt}" / f"hour={hour}" / "items.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {"ingested_at": f"{dt}T{hour}:00:00+00:00", "limit": len(items), "items": items}
    target.write_text(json.dumps(payload))


def test_silver_dedupes_across_bronze_files(tmp_path: Path, fake_items: dict[int, dict]) -> None:
    bronze = tmp_path / "bronze"
    items = list(fake_items.values())
    # Same item in two bronze files at different hours.
    _write_bronze_file(bronze, "2026-05-06", "10", items)
    _write_bronze_file(bronze, "2026-05-06", "11", items[:2])

    silver = tmp_path / "silver"
    n = bronze_to_silver(bronze, silver)
    assert n == len(fake_items)  # 4 unique ids despite duplicates


def test_silver_derives_domain_and_is_story(tmp_path: Path, fake_items: dict[int, dict]) -> None:
    bronze = tmp_path / "bronze"
    _write_bronze_file(bronze, "2026-05-06", "10", list(fake_items.values()))
    silver = tmp_path / "silver"
    bronze_to_silver(bronze, silver)

    df = pl.read_parquet(silver / "items.parquet")
    duckdb_row = df.filter(pl.col("url") == "https://duckdb.org/blog/v1.1").row(0, named=True)
    assert duckdb_row["domain"] == "duckdb.org"
    assert duckdb_row["is_story"] is True

    no_url_row = df.filter(pl.col("id") == 1004).row(0, named=True)
    assert no_url_row["domain"] is None


def test_silver_no_op_on_empty_bronze(tmp_path: Path) -> None:
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    silver = tmp_path / "silver"
    assert bronze_to_silver(bronze, silver) == 0


def test_gold_marts_built_from_silver(tmp_path: Path, fake_items: dict[int, dict]) -> None:
    bronze = tmp_path / "bronze"
    _write_bronze_file(bronze, "2026-05-06", "10", list(fake_items.values()))
    silver = tmp_path / "silver"
    bronze_to_silver(bronze, silver)
    gold = tmp_path / "gold"
    paths = build_gold(silver, gold)

    assert paths["top_authors"].exists()
    assert paths["top_domains"].exists()
    assert paths["hourly_story_rate"].exists()

    authors = pl.read_parquet(paths["top_authors"])
    # alice should be #1 — she has 2 stories totalling 425+88=513 points
    assert authors.row(0, named=True)["author"] == "alice"
    assert authors.row(0, named=True)["items"] == 2
