"""hn_ingestion: hourly Bronze landing.

Pulls the current HN top-50 stories every hour and writes one JSON file under
`/opt/airflow/data/bronze/dt=YYYY-MM-DD/hour=HH/items.json`.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

from hn_lake.bronze import land_bronze


def _run_bronze() -> None:
    base_url = os.environ.get("HN_BASE_URL", "https://hacker-news.firebaseio.com/v0")
    limit = int(os.environ.get("HN_TOP_STORIES_LIMIT", "50"))
    bronze_dir = Path(os.environ.get("BRONZE_DIR", "/opt/airflow/data/bronze"))
    land_bronze(bronze_dir, base_url, limit)


with DAG(
    dag_id="hn_ingestion",
    description="Hourly Hacker News top-N -> Bronze JSON",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "wassim",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["hn", "bronze"],
) as dag:
    PythonOperator(task_id="land_bronze", python_callable=_run_bronze)
