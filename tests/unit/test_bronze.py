"""Tests for the Bronze layer."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import respx

from hn_lake.bronze import land_bronze, list_bronze_files
from hn_lake.bronze.land import _partition_path

BASE = "https://hacker-news.firebaseio.com/v0"


def test_partition_path_uses_hive_layout(tmp_path: Path) -> None:
    ts = datetime(2026, 5, 6, 14, 30, tzinfo=UTC)
    path = _partition_path(tmp_path, ts)
    assert path.parts[-3:] == ("dt=2026-05-06", "hour=14", "items.json")


def test_land_bronze_writes_payload(
    tmp_path: Path, fake_top_ids: list[int], fake_items: dict[int, dict]
) -> None:
    with respx.mock:
        respx.get(f"{BASE}/topstories.json").mock(
            return_value=httpx.Response(200, json=fake_top_ids)
        )
        for item_id in fake_top_ids:
            respx.get(f"{BASE}/item/{item_id}.json").mock(
                return_value=httpx.Response(200, json=fake_items[item_id])
            )

        ts = datetime(2026, 1, 2, 3, 4, tzinfo=UTC)
        out = land_bronze(tmp_path, BASE, limit=4, now=ts)

    assert out.exists()
    payload = json.loads(out.read_text())
    assert payload["limit"] == 4
    assert payload["ingested_at"].startswith("2026-01-02T03:04")
    assert {i["id"] for i in payload["items"]} == set(fake_top_ids)


def test_list_bronze_files_finds_partitioned_outputs(
    tmp_path: Path, fake_top_ids: list[int], fake_items: dict[int, dict]
) -> None:
    with respx.mock:
        respx.get(f"{BASE}/topstories.json").mock(
            return_value=httpx.Response(200, json=fake_top_ids)
        )
        for item_id in fake_top_ids:
            respx.get(f"{BASE}/item/{item_id}.json").mock(
                return_value=httpx.Response(200, json=fake_items[item_id])
            )
        land_bronze(tmp_path, BASE, limit=4, now=datetime(2026, 1, 1, 12, tzinfo=UTC))
        land_bronze(tmp_path, BASE, limit=4, now=datetime(2026, 1, 1, 13, tzinfo=UTC))

    files = list_bronze_files(tmp_path)
    assert len(files) == 2
    assert all(f.name == "items.json" for f in files)
