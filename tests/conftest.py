"""Pytest fixtures."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from hn_lake.config import reset_settings


@pytest.fixture(autouse=True)
def _reset_settings() -> Iterator[None]:
    reset_settings()
    yield
    reset_settings()


@pytest.fixture
def fake_top_ids() -> list[int]:
    return [1001, 1002, 1003, 1004]


@pytest.fixture
def fake_items(fake_top_ids: list[int]) -> dict[int, dict]:
    return {
        1001: {
            "id": 1001,
            "type": "story",
            "by": "alice",
            "title": "DuckDB hits 1.1 with native Iceberg support",
            "url": "https://duckdb.org/blog/v1.1",
            "score": 425,
            "descendants": 80,
            "time": 1735689600,  # 2025-01-01 00:00:00 UTC
        },
        1002: {
            "id": 1002,
            "type": "story",
            "by": "bob",
            "title": "Polars vs Pandas: a 2025 benchmark",
            "url": "https://pola.rs/posts/benchmark-2025",
            "score": 312,
            "descendants": 145,
            "time": 1735693200,
        },
        1003: {
            "id": 1003,
            "type": "story",
            "by": "alice",
            "title": "On the elegance of CTEs",
            "url": "https://blog.example.com/ctes",
            "score": 88,
            "descendants": 12,
            "time": 1735696800,
        },
        1004: {
            "id": 1004,
            "type": "story",
            "by": "carol",
            # url deliberately missing — silver should keep null domain
            "title": "Ask HN: best book on data modelling?",
            "score": 21,
            "descendants": 33,
            "time": 1735700400,
        },
    }
