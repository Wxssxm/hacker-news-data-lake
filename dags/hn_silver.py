"""hn_silver: daily Bronze -> Silver promotion.

Waits for at least one successful `hn_ingestion` run today (an
ExternalTaskSensor with `execution_delta=timedelta(hours=1)` would line up
the most recent hourly bronze run with this daily run).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

from airflow import DAG
from hn_lake.silver import bronze_to_silver


def _run_silver() -> None:
    bronze_dir = Path(os.environ.get("BRONZE_DIR", "/opt/airflow/data/bronze"))
    silver_dir = Path(os.environ.get("SILVER_DIR", "/opt/airflow/data/silver"))
    bronze_to_silver(bronze_dir, silver_dir)


with DAG(
    dag_id="hn_silver",
    description="Daily Bronze -> Silver Parquet promotion",
    schedule="0 5 * * *",  # 05:00 UTC, after a full night of hourly bronze runs
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "wassim",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["hn", "silver"],
) as dag:
    wait_for_bronze = ExternalTaskSensor(
        task_id="wait_for_recent_bronze",
        external_dag_id="hn_ingestion",
        external_task_id="land_bronze",
        # Look back 4 hours to find the most recent successful ingestion.
        execution_delta=timedelta(hours=1),
        timeout=60 * 60,
        mode="reschedule",
        allowed_states=["success"],
    )

    silver = PythonOperator(task_id="silver_transform", python_callable=_run_silver)

    wait_for_bronze >> silver
