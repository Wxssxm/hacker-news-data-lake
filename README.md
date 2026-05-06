# Hacker News Data Lake

> Bronze/Silver/Gold data lake on the Hacker News Firebase API, orchestrated by **Airflow** with MinIO (S3-compatible) backing and partitioned Parquet. Three DAGs chained via `ExternalTaskSensor`, async ingestion with bounded concurrency, DuckDB-built Gold marts.

[![CI](https://github.com/wxssxm/hacker-news-data-lake/actions/workflows/ci.yml/badge.svg)](https://github.com/wxssxm/hacker-news-data-lake/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow)](https://airflow.apache.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

The Hacker News Firebase API is free, key-less, and just busy enough to make a real-world demonstration interesting. This project lands its top stories every hour, dedupes + parses them daily, and produces a few analytics marts — the whole stack is a `docker compose --profile airflow up` away.

## DAG topology

```mermaid
flowchart LR
    subgraph schedule["Hourly"]
      A[hn_ingestion<br/>land_bronze]
    end

    subgraph daily1["Daily — 05:00 UTC"]
      B[hn_silver<br/>silver_transform]
    end

    subgraph daily2["Daily — 05:30 UTC"]
      C[hn_gold<br/>gold_build]
    end

    A -->|ExternalTaskSensor<br/>delta=1h, mode=reschedule| B
    B -->|ExternalTaskSensor<br/>delta=30m, mode=reschedule| C

    A -.-> X[(Bronze<br/>JSON, partitioned by dt/hour)]
    B -.-> Y[(Silver<br/>items.parquet, deduped)]
    C -.-> Z[(Gold<br/>top_authors · top_domains · hourly_story_rate)]

    style A fill:#CD7F32,color:#fff
    style B fill:#C0C0C0
    style C fill:#FFD700
```

Why `mode="reschedule"` on the sensors? They run every poke, free their worker slot in between, and pick back up later. With three sensors in a daily schedule, this prevents starvation on small Airflow installations.

## Architecture

```mermaid
flowchart LR
    subgraph host[host]
        S[HN Firebase API<br/>topstories.json + item/{id}.json]
    end

    subgraph compose[docker compose --profile airflow]
        AW[Airflow<br/>LocalExecutor]
        PG[(Postgres<br/>airflow metadata)]
        MN[(MinIO<br/>S3-compatible)]
    end

    AW -->|hn_ingestion| S
    S -->|httpx async + tenacity| AW
    AW --> MN
    AW --> PG

    style S fill:#FF6600,color:#fff
    style AW fill:#017CEE,color:#fff
```

In production you'd point Bronze/Silver/Gold at MinIO (or any S3-compatible store) — DuckDB and Polars both read S3 natively. The compose stack ships MinIO so you can swap the local-disk backend for S3 with a `data/` → `s3://hn-lake/` substitution and zero code changes.

## Stack

| Layer | Technology |
| --- | --- |
| API | [Hacker News Firebase API](https://github.com/HackerNews/API) (free, key-less) |
| HTTP | [httpx](https://www.python-httpx.org) async + [tenacity](https://tenacity.readthedocs.io) retry, 10-concurrent-request semaphore |
| Storage | Parquet (zstd) on local disk or MinIO/S3 |
| Bronze | Raw JSON, Hive-partitioned `dt=YYYY-MM-DD/hour=HH/items.json` |
| Silver | Single `items.parquet` after dedup + `domain` + `is_story` derivation |
| Gold | DuckDB SQL → 3 Parquet marts |
| Orchestrator | [Apache Airflow 2.10](https://airflow.apache.org) with `LocalExecutor`, Postgres metadata DB |
| Sensors | `ExternalTaskSensor` chaining the 3 DAGs |
| Object store | MinIO (S3-compatible) |
| CLI | [Typer](https://typer.tiangolo.com) for offline runs |
| Tests | pytest + [respx](https://lundberg.github.io/respx) (HTTP mocks) |
| CI / packaging | GitHub Actions, [uv](https://docs.astral.sh/uv/), multi-stage Docker |

## Quickstart — full Airflow stack

```bash
git clone https://github.com/wxssxm/hacker-news-data-lake.git
cd hacker-news-data-lake
cp .env.example .env

# Bring up Airflow webserver + scheduler + Postgres + MinIO
make airflow-up

# Open the Airflow UI: admin / admin
open http://localhost:8080

# Open MinIO console: minio_admin / minio_dev_only
open http://localhost:9001

# Tear down
make airflow-down
```

The first time it runs, the `airflow-init` service creates the metadata DB schema and an `admin` user. The 3 DAGs (`hn_ingestion`, `hn_silver`, `hn_gold`) appear paused; click the toggles to enable them.

## Quickstart — offline / no Airflow

```bash
make install
uv run hn-lake bronze       # pulls top-50 HN stories -> data/bronze/dt=…/hour=…/items.json
uv run hn-lake silver       # parses every bronze file -> data/silver/items.parquet
uv run hn-lake gold         # builds the 3 marts -> data/gold/

# Or run all 3 phases in one go
uv run hn-lake all
```

The CLI runs the same Python functions the Airflow tasks call, so anything that works locally works in Airflow.

## Layers

### Bronze — `hn_lake.bronze.land`

```python
land_bronze(bronze_dir, base_url, limit, *, now=None) -> Path
```

- Pulls the current top-N story IDs from `/v0/topstories.json`
- Fan-outs to `/v0/item/{id}.json` with a 10-concurrent-request semaphore
- Persists the response as `dt=YYYY-MM-DD/hour=HH/items.json`
- Idempotent at hour granularity (re-running within the same hour overwrites the file)
- Tenacity retries 4× on 5xx + timeouts + network errors

### Silver — `hn_lake.silver.transform`

```python
bronze_to_silver(bronze_dir, silver_dir) -> int
```

- Reads every `items.json` under `bronze_dir`
- Normalises into a strict 12-column schema (`id`, `type`, `by`, `title`, `url`, `domain`, `score`, `descendants`, `created_at`, `ingested_at`, `created_dt`, `is_story`)
- **Dedupes on `id`** so the same story appearing in 5 hourly bronze files lands once in Silver
- Derives `domain` via `urlparse` + `removeprefix("www.")`
- Writes a single `silver/items.parquet`

### Gold — `hn_lake.gold.marts`

```python
build_gold(silver_dir, gold_dir) -> dict[str, Path]
```

Three Parquet marts via DuckDB SQL:

| Mart | What it is |
| --- | --- |
| `top_authors` | Top 50 authors by `SUM(score)` over their stories |
| `top_domains` | Top 30 domains by aggregate score and story count |
| `hourly_story_rate` | Stories grouped by hour-of-day (UTC) — when does the front page get the most action? |

## DAGs

```
dags/
├── hn_ingestion.py    # @hourly, 2 retries, no sensor (no upstream)
├── hn_silver.py       # 0 5 * * *, sensor on hn_ingestion (1h delta)
└── hn_gold.py         # 30 5 * * *, sensor on hn_silver (30m delta)
```

Each DAG is a thin wrapper over the corresponding `hn_lake` function — orchestration is on top, business logic stays in the package. This means everything is unit-testable without spinning up Airflow.

## CLI

```bash
hn-lake --help                   # discover commands
hn-lake bronze                   # one-shot Bronze landing
hn-lake silver                   # promote every Bronze -> Silver
hn-lake gold                     # build Gold marts
hn-lake all                      # bronze + silver + gold
hn-lake backfill --days 7        # re-run silver+gold for the last 7 days
```

## Project layout

```
hacker-news-data-lake/
├── src/hn_lake/
│   ├── api/           # async httpx + tenacity client
│   ├── bronze/        # land_bronze, list_bronze_files
│   ├── silver/        # bronze_to_silver, _domain
│   ├── gold/          # build_gold (DuckDB SQL)
│   ├── cli.py         # Typer CLI
│   └── config.py      # pydantic-settings
├── dags/              # 3 Airflow DAG files
├── tests/unit/        # 14 tests, 88% coverage
├── docker/airflow.Dockerfile   # Airflow image with hn_lake installed
├── docker-compose.yml          # profile=airflow brings up the full stack
├── pyproject.toml
└── README.md
```

## Testing

```bash
make test                  # 14 tests, 88% coverage, 70% CI gate
uv run pytest -v
```

| Suite | What it covers |
| --- | --- |
| `test_api` | respx-mocked Firebase: top-N IDs, single item fetch, fan-out, 4xx swallow, context-manager guard |
| `test_bronze` | Hive partition path, end-to-end land + JSON shape, list across multiple hours |
| `test_silver_gold` | Domain extraction edge cases, dedup across files, derived columns, Gold marts content |

The Python core is fully covered by unit tests with no Airflow runtime needed. DAG files are intentionally thin (3-15 lines of orchestration) and tested at the wrapped-function level.

## Reliability touches

- **Bounded concurrency** on the API client (`asyncio.Semaphore(10)`) — the HN Firebase endpoint is public and small, no need to hammer it.
- **Idempotent layers** — re-running any phase produces deterministic outputs; bronze overwrites at hour granularity, silver dedupes on `id`, gold rewrites its 3 Parquet outputs.
- **Sensors in `reschedule` mode** — small Airflow installs (1-2 workers) don't get blocked by long-poking sensors.
- **Tenacity retries on 5xx + timeout + network**, not on 4xx — pulling a deleted item shouldn't retry 4 times.
- **Per-item resilience** — if one HN item fails to fetch, the run still completes with the rest.

## Roadmap

- [ ] Bronze partitions written directly to MinIO (the `data/` mount is local for now)
- [ ] OpenLineage events emitted from each DAG run (similar to `retail-lakehouse`)
- [ ] Add a `comments` ingestion stream and a "controversy" mart (high-comment / low-score ratio)
- [ ] Switch to `KubernetesExecutor` and run on a tiny kind cluster
- [ ] Backfill the full HN history (~4 GB of items) using the `maxitem` endpoint

## License

MIT — see [LICENSE](LICENSE).

## Author

**Wassim Fayala** — Data Engineer apprenti @ La Forge (Paris)

[LinkedIn](https://www.linkedin.com/in/wassim-fayala/) · wassimfayala2@gmail.com
