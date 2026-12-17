"""Daily DAG reusing the pipeline API trigger for daily greenhouse analytics."""

from __future__ import annotations

from datetime import datetime

from airflow.operators.python import PythonOperator
from hourly_greenhouse_pipeline import trigger_pipeline, wait_for_pipeline

from airflow import DAG

with DAG(
    "daily_greenhouse_analytics",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2},
    tags=["smart-greenhouse"],
) as dag:
    trigger = PythonOperator(
        task_id="trigger_daily_spark_analytics",
        python_callable=trigger_pipeline,
    )
    verify = PythonOperator(
        task_id="verify_daily_gold_outputs",
        python_callable=wait_for_pipeline,
    )
    trigger >> verify
