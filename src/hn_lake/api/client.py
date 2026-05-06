"""Async client for the Hacker News Firebase API.

The Firebase endpoint is open + key-less but rate-limited. We pull the top-N
story IDs in one call and then fan out to fetch each item concurrently with
a bounded semaphore so we don't accidentally DoS the endpoint.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable

import httpx
from loguru import logger
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

CONCURRENT_FETCH_LIMIT = 10


class HNClient:
    def __init__(
        self,
        base_url: str,
        timeout: int = 20,
        max_retries: int = 4,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._max_retries = max_retries
        self._client = client
        self._owns_client = client is None

    async def __aenter__(self) -> HNClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self._timeout)
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _retrying(self) -> AsyncRetrying:
        return AsyncRetrying(
            retry=retry_if_exception_type(
                (httpx.TimeoutException, httpx.HTTPStatusError, httpx.NetworkError)
            ),
            wait=wait_exponential(multiplier=2, min=2, max=20),
            stop=stop_after_attempt(self._max_retries),
            reraise=True,
        )

    async def _get_json(self, path: str) -> dict | list | None:
        if self._client is None:
            raise RuntimeError("Use HNClient as an async context manager.")
        retrying = await self._retrying()
        async for attempt in retrying:
            with attempt:
                resp = await self._client.get(f"{self._base_url}/{path}")
                resp.raise_for_status()
                return resp.json()
        return None  # pragma: no cover - retrying always returns or raises

    async def fetch_top_story_ids(self, limit: int) -> list[int]:
        ids = await self._get_json("topstories.json")
        assert isinstance(ids, list)
        return ids[:limit]

    async def fetch_item(self, item_id: int) -> dict | None:
        raw = await self._get_json(f"item/{item_id}.json")
        if raw is None or not isinstance(raw, dict):
            return None
        return raw


async def _fetch_items_concurrently(
    client: HNClient, ids: Iterable[int], concurrency: int = CONCURRENT_FETCH_LIMIT
) -> list[dict]:
    sem = asyncio.Semaphore(concurrency)
    items: list[dict] = []

    async def _bounded(i: int) -> None:
        async with sem:
            try:
                item = await client.fetch_item(i)
            except (httpx.HTTPError, ValueError) as exc:
                logger.error("fetch failed for item {}: {}", i, exc)
                return
            if item is not None:
                items.append(item)

    await asyncio.gather(*(_bounded(i) for i in ids))
    return items


async def fetch_top_stories_with_items(
    base_url: str,
    limit: int,
    *,
    timeout: int = 20,
    max_retries: int = 4,
) -> list[dict]:
    """Fetch top-N story IDs then fan out to grab each item. Returns the items only."""
    async with HNClient(base_url, timeout=timeout, max_retries=max_retries) as client:
        ids = await client.fetch_top_story_ids(limit)
        items = await _fetch_items_concurrently(client, ids)
    logger.success("Fetched {}/{} HN items", len(items), len(ids))
    return items
