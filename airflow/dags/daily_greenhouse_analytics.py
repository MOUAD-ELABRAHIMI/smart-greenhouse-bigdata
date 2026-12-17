"""Daily DAG that triggers Spark MLlib analytics and verifies Gold outputs."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from pipeline_client import (
    check_daily_ml_quality,
    trigger_spark_job,
    wait_for_completion,
)

from airflow import DAG
from config.settings import get_settings

DEFAULT_ARGS = {
    "owner": "smart-greenhouse",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=15),
}


def _api_url() -> str:
    return get_settings().pipeline_api_url


def _trigger_daily(ti) -> dict:
    return trigger_spark_job("daily_ml", ti=ti, base_url=_api_url())


def _wait_daily(ti) -> dict:
    return wait_for_completion(
        ti=ti,
        trigger_task_id="trigger_daily_ml_and_hudi_audit",
        base_url=_api_url(),
    )


def _check_daily_gold_quality() -> dict:
    return check_daily_ml_quality(gold_dir=get_settings().dashboard_gold_dir)


with DAG(
    dag_id="daily_greenhouse_analytics",
    description="Daily orchestration: trigger Spark MLlib training + Hudi audit, wait, and validate ML Gold outputs",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["smart-greenhouse", "daily", "mllib"],
) as dag:
    trigger = PythonOperator(
        task_id="trigger_daily_ml_and_hudi_audit",
        python_callable=_trigger_daily,
    )
    verify = PythonOperator(
        task_id="wait_for_daily_ml_completion",
        python_callable=_wait_daily,
    )
    quality = PythonOperator(
        task_id="validate_daily_ml_predictions_and_metrics",
        python_callable=_check_daily_gold_quality,
    )

    trigger >> verify >> quality
