"""Bronze layer: write the raw HN response as JSON to a partitioned path.

Each ingestion run produces a single JSON file under
`bronze/dt=YYYY-MM-DD/hour=HH/items.json`. Re-running within the same hour
overwrites that file (keeping bronze idempotent at hour granularity).
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path

from loguru import logger

from hn_lake.api import fetch_top_stories_with_items


def _partition_path(bronze_dir: Path, ts: datetime) -> Path:
    return bronze_dir / f"dt={ts:%Y-%m-%d}" / f"hour={ts:%H}" / "items.json"


def land_bronze(
    bronze_dir: Path,
    base_url: str,
    limit: int,
    *,
    now: datetime | None = None,
    timeout: int = 20,
    max_retries: int = 4,
) -> Path:
    """Pull current HN top-N items, write them as a single JSON file. Returns the path."""
    ts = now or datetime.now(tz=UTC)
    out = _partition_path(bronze_dir, ts)
    out.parent.mkdir(parents=True, exist_ok=True)

    items = asyncio.run(
        fetch_top_stories_with_items(base_url, limit, timeout=timeout, max_retries=max_retries)
    )

    payload = {"ingested_at": ts.isoformat(), "limit": limit, "items": items}
    out.write_text(json.dumps(payload, ensure_ascii=False))
    logger.success("bronze: wrote {} items to {}", len(items), out)
    return out


def list_bronze_files(bronze_dir: Path) -> list[Path]:
    return sorted(bronze_dir.rglob("items.json"))
