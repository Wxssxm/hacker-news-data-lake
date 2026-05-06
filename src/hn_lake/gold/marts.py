"""Gold marts built on Silver via DuckDB SQL.

Three Parquet outputs:
- top_authors: top-50 authors by total score (window over silver)
- top_domains: top-30 domains by aggregate score and story count
- hourly_story_rate: stories per hour-of-day (UTC) across the lake
"""

from __future__ import annotations

from pathlib import Path

import duckdb
from loguru import logger


def build_gold(silver_dir: Path, gold_dir: Path) -> dict[str, Path]:
    silver_path = silver_dir / "items.parquet"
    if not silver_path.exists():
        raise FileNotFoundError(f"silver parquet missing at {silver_path}")

    gold_dir.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}

    with duckdb.connect(":memory:") as con:
        # top authors
        out = gold_dir / "top_authors.parquet"
        con.execute(f"""
            COPY (
                SELECT "by" AS author,
                       COUNT(*)        AS items,
                       SUM(score)      AS total_score,
                       ROUND(AVG(score), 1) AS avg_score
                FROM read_parquet('{silver_path}')
                WHERE "by" IS NOT NULL AND is_story
                GROUP BY "by"
                ORDER BY total_score DESC
                LIMIT 50
            ) TO '{out}' (FORMAT 'parquet', COMPRESSION 'zstd')
            """)
        paths["top_authors"] = out

        # top domains
        out = gold_dir / "top_domains.parquet"
        con.execute(f"""
            COPY (
                SELECT domain,
                       COUNT(*)   AS stories,
                       SUM(score) AS total_score,
                       ROUND(AVG(score), 1) AS avg_score
                FROM read_parquet('{silver_path}')
                WHERE domain IS NOT NULL AND is_story
                GROUP BY domain
                ORDER BY total_score DESC
                LIMIT 30
            ) TO '{out}' (FORMAT 'parquet', COMPRESSION 'zstd')
            """)
        paths["top_domains"] = out

        # hourly story rate
        out = gold_dir / "hourly_story_rate.parquet"
        con.execute(f"""
            COPY (
                SELECT EXTRACT(hour FROM created_at)::INT AS hour_of_day,
                       COUNT(*)   AS stories,
                       ROUND(AVG(score), 1) AS avg_score
                FROM read_parquet('{silver_path}')
                WHERE is_story
                GROUP BY hour_of_day
                ORDER BY hour_of_day
            ) TO '{out}' (FORMAT 'parquet', COMPRESSION 'zstd')
            """)
        paths["hourly_story_rate"] = out

    for name, path in paths.items():
        logger.success("gold: built {} -> {}", name, path)
    return paths
