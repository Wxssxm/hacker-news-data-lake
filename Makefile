.PHONY: help install bronze silver gold all backfill airflow-up airflow-down test lint format clean

help:
	@echo "Available targets:"
	@echo "  install        Create venv + install dev deps"
	@echo "  bronze         Pull HN top stories -> data/bronze/"
	@echo "  silver         Bronze -> Silver (parsed parquet)"
	@echo "  gold           Silver -> Gold (analytics marts)"
	@echo "  all            bronze + silver + gold"
	@echo "  backfill       Re-run all 3 phases for the past 7 days of bronze events"
	@echo "  airflow-up     Start Airflow + MinIO (docker-compose)"
	@echo "  airflow-down   Stop the Airflow stack"
	@echo "  test           pytest with coverage"
	@echo "  lint           ruff + black checks"
	@echo "  format         Auto-fix lint and format"
	@echo "  clean          Remove venv, caches, and lake outputs"

install:
	uv venv --python 3.11
	uv pip install -e ".[dev]"

bronze:
	uv run hn-lake bronze

silver:
	uv run hn-lake silver

gold:
	uv run hn-lake gold

all:
	uv run hn-lake all

backfill:
	uv run hn-lake backfill --days 7

airflow-up:
	docker compose --profile airflow up -d --build

airflow-down:
	docker compose --profile airflow down -v

test:
	uv run pytest --cov=src/hn_lake --cov-report=term-missing --cov-fail-under=70

lint:
	uv run ruff check . && uv run black --check .

format:
	uv run ruff check --fix . && uv run black .

clean:
	rm -rf .venv __pycache__ .pytest_cache .ruff_cache .coverage htmlcov dist build
	rm -rf data/bronze data/silver data/gold
	find . -type d -name __pycache__ -exec rm -rf {} +
