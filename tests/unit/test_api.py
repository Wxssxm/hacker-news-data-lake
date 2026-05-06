"""Tests for the HN API client."""

from __future__ import annotations

import httpx
import pytest
import respx

from hn_lake.api import HNClient, fetch_top_stories_with_items

BASE = "https://hacker-news.firebaseio.com/v0"


@pytest.mark.asyncio
async def test_fetch_top_story_ids(fake_top_ids: list[int]) -> None:
    with respx.mock:
        respx.get(f"{BASE}/topstories.json").mock(
            return_value=httpx.Response(200, json=fake_top_ids)
        )
        async with HNClient(BASE) as client:
            ids = await client.fetch_top_story_ids(limit=3)
        assert ids == fake_top_ids[:3]


@pytest.mark.asyncio
async def test_fetch_item_returns_dict(fake_items: dict[int, dict]) -> None:
    item = fake_items[1001]
    with respx.mock:
        respx.get(f"{BASE}/item/1001.json").mock(return_value=httpx.Response(200, json=item))
        async with HNClient(BASE) as client:
            got = await client.fetch_item(1001)
        assert got == item


@pytest.mark.asyncio
async def test_fetch_top_stories_with_items(
    fake_top_ids: list[int], fake_items: dict[int, dict]
) -> None:
    with respx.mock:
        respx.get(f"{BASE}/topstories.json").mock(
            return_value=httpx.Response(200, json=fake_top_ids)
        )
        for item_id in fake_top_ids:
            respx.get(f"{BASE}/item/{item_id}.json").mock(
                return_value=httpx.Response(200, json=fake_items[item_id])
            )

        items = await fetch_top_stories_with_items(BASE, limit=4)

    assert len(items) == 4
    assert {i["id"] for i in items} == set(fake_top_ids)


@pytest.mark.asyncio
async def test_fetch_item_swallows_failure_and_returns_none() -> None:
    with respx.mock:
        respx.get(f"{BASE}/topstories.json").mock(return_value=httpx.Response(200, json=[42]))
        respx.get(f"{BASE}/item/42.json").mock(return_value=httpx.Response(404))
        items = await fetch_top_stories_with_items(BASE, limit=1, max_retries=1)
    # 404 raises HTTPStatusError -> retried -> still 404 -> swallowed in concurrent fetch
    assert items == []


@pytest.mark.asyncio
async def test_using_outside_context_manager_raises() -> None:
    client = HNClient(BASE)
    with pytest.raises(RuntimeError, match="async context manager"):
        await client.fetch_item(1)
