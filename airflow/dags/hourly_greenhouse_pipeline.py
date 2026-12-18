"""Hourly DAG that triggers the Spark/Hudi batch pipeline and verifies Gold outputs."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from pipeline_client import (
    check_gold_quality,
    trigger_ingestion,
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


def _ingest_task() -> dict:
    return trigger_ingestion(base_url=_api_url())


def _trigger_hourly(ti) -> dict:
    return trigger_spark_job("hourly", ti=ti, base_url=_api_url())


def _wait_hourly(ti) -> dict:
    return wait_for_completion(
        ti=ti,
        trigger_task_id="trigger_spark_hudi_processing",
        base_url=_api_url(),
    )


def _check_gold_quality() -> dict:
    return check_gold_quality(gold_dir=get_settings().dashboard_gold_dir)


with DAG(
    dag_id="hourly_greenhouse_pipeline",
    description="Hourly orchestration: trigger ingestion, Spark/Hudi batch job, wait, and verify Gold data",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["smart-greenhouse", "hourly"],
) as dag:
    ingest = PythonOperator(
        task_id="trigger_sensor_ingestion",
        python_callable=_ingest_task,
    )
    trigger = PythonOperator(
        task_id="trigger_spark_hudi_processing",
        python_callable=_trigger_hourly,
    )
    verify = PythonOperator(
        task_id="verify_gold_outputs",
        python_callable=_wait_hourly,
    )
    quality = PythonOperator(
        task_id="check_gold_data_quality",
        python_callable=_check_gold_quality,
    )

    ingest >> trigger >> verify >> quality
