"""Silver: parse + clean + dedupe HN items into Parquet.

Reads every Bronze JSON file under `bronze_dir`, normalises the items into
a strict schema, dedupes on `id`, derives a `domain` column (host of the URL
when present), and writes the result as a single Parquet file partitioned by
the date the item was created (`created_dt`).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

import polars as pl
from loguru import logger

from hn_lake.bronze import list_bronze_files

SILVER_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.Int64,
    "type": pl.Utf8,
    "by": pl.Utf8,
    "title": pl.Utf8,
    "url": pl.Utf8,
    "domain": pl.Utf8,
    "score": pl.Int64,
    "descendants": pl.Int64,
    "created_at": pl.Datetime("us", "UTC"),
    "ingested_at": pl.Datetime("us", "UTC"),
    "created_dt": pl.Date,
    "is_story": pl.Boolean,
}


def _domain(url: str | None) -> str | None:
    if not url:
        return None
    try:
        host = urlparse(url).hostname
        if host is None:
            return None
        host = host.lower()
        return host.removeprefix("www.")
    except ValueError:
        return None


def load_bronze_payloads(bronze_dir: Path) -> list[dict]:
    """Read every items.json under bronze_dir, return a flat list of dicts.

    Each dict carries an injected `_ingested_at` so silver can preserve the
    ingestion timestamp without relying on file mtime.
    """
    rows: list[dict] = []
    for path in list_bronze_files(bronze_dir):
        try:
            payload = json.loads(path.read_text())
        except json.JSONDecodeError as exc:
            logger.warning("skipping malformed bronze file {}: {}", path, exc)
            continue
        for item in payload.get("items", []):
            if not isinstance(item, dict):
                continue
            item = {**item, "_ingested_at": payload.get("ingested_at")}
            rows.append(item)
    return rows


def bronze_to_silver(bronze_dir: Path, silver_dir: Path) -> int:
    """Aggregate every bronze JSON into a single deduped Silver parquet."""
    rows = load_bronze_payloads(bronze_dir)
    if not rows:
        logger.warning("bronze_to_silver: no bronze files found in {}", bronze_dir)
        return 0

    df = pl.from_dicts(rows, infer_schema_length=len(rows))

    # Optional columns may not be present in every payload — tolerate missing ones.
    for col, default in (("title", None), ("url", None), ("descendants", 0), ("score", 0)):
        if col not in df.columns:
            df = df.with_columns(pl.lit(default).alias(col))

    df = df.with_columns(
        pl.col("time")
        .cast(pl.Int64, strict=False)
        .map_elements(
            lambda t: datetime.fromtimestamp(t, tz=UTC) if t is not None else None,
            return_dtype=pl.Datetime("us", "UTC"),
        )
        .alias("created_at"),
        pl.col("_ingested_at")
        .str.to_datetime(time_unit="us", time_zone="UTC", strict=False)
        .alias("ingested_at"),
        pl.col("url").map_elements(_domain, return_dtype=pl.Utf8).alias("domain"),
        (pl.col("type") == "story").alias("is_story"),
    )
    df = df.with_columns(pl.col("created_at").dt.date().alias("created_dt"))

    df = (
        df.select(
            "id",
            "type",
            pl.col("by").alias("by"),
            "title",
            "url",
            "domain",
            pl.col("score").cast(pl.Int64),
            pl.col("descendants").cast(pl.Int64),
            "created_at",
            "ingested_at",
            "created_dt",
            "is_story",
        )
        .filter(pl.col("id").is_not_null())
        .unique(subset=["id"])
        .sort("created_at")
    )

    silver_dir.mkdir(parents=True, exist_ok=True)
    out = silver_dir / "items.parquet"
    df.write_parquet(out, compression="zstd")
    logger.success("silver: wrote {} rows to {}", df.height, out)
    return df.height
