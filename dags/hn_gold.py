"""hn_gold: daily Silver -> Gold marts."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

from airflow import DAG
from hn_lake.gold import build_gold


def _run_gold() -> None:
    silver_dir = Path(os.environ.get("SILVER_DIR", "/opt/airflow/data/silver"))
    gold_dir = Path(os.environ.get("GOLD_DIR", "/opt/airflow/data/gold"))
    build_gold(silver_dir, gold_dir)


with DAG(
    dag_id="hn_gold",
    description="Daily Silver -> Gold marts (top authors, domains, hourly story rate)",
    schedule="30 5 * * *",  # 30 minutes after hn_silver
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "wassim",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["hn", "gold"],
) as dag:
    wait_for_silver = ExternalTaskSensor(
        task_id="wait_for_silver",
        external_dag_id="hn_silver",
        external_task_id="silver_transform",
        execution_delta=timedelta(minutes=30),
        timeout=60 * 60,
        mode="reschedule",
        allowed_states=["success"],
    )

    gold = PythonOperator(task_id="gold_build", python_callable=_run_gold)

    wait_for_silver >> gold
