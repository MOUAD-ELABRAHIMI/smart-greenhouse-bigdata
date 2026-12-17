"""Daily DAG reusing the pipeline API trigger for daily greenhouse analytics."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from pipeline_client import (
    check_gold_quality,
    check_health,
    consume_weather_xcom,
    fetch_weather_xcom,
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


def _health_task() -> dict:
    return check_health(base_url=_api_url())


def _fetch_weather_task(ti) -> dict:
    return fetch_weather_xcom(ti=ti, city="Tiznit,MA")


def _consume_weather_task(ti) -> dict:
    return consume_weather_xcom(ti=ti, source_task_id="fetch_daily_weather_context")


def _trigger_daily(ti) -> dict:
    return trigger_spark_job("daily_ml", ti=ti, base_url=_api_url())


def _wait_daily(ti) -> dict:
    return wait_for_completion(
        ti=ti,
        trigger_task_id="trigger_daily_spark_analytics",
        base_url=_api_url(),
    )


def _check_daily_gold_quality() -> dict:
    return check_gold_quality(gold_dir=get_settings().dashboard_gold_dir)


with DAG(
    dag_id="daily_greenhouse_analytics",
    description="Daily orchestration: API health, weather XCom, Spark MLlib analytics, Gold quality",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["smart-greenhouse", "daily", "mllib"],
) as dag:
    health = PythonOperator(
        task_id="check_pipeline_api_health",
        python_callable=_health_task,
    )
    fetch_weather = PythonOperator(
        task_id="fetch_daily_weather_context",
        python_callable=_fetch_weather_task,
    )
    log_weather = PythonOperator(
        task_id="log_daily_weather_from_xcom",
        python_callable=_consume_weather_task,
    )
    trigger = PythonOperator(
        task_id="trigger_daily_spark_analytics",
        python_callable=_trigger_daily,
    )
    verify = PythonOperator(
        task_id="verify_daily_gold_outputs",
        python_callable=_wait_daily,
    )
    quality = PythonOperator(
        task_id="check_daily_gold_data_quality",
        python_callable=_check_daily_gold_quality,
    )

    health >> fetch_weather >> log_weather >> trigger >> verify >> quality
