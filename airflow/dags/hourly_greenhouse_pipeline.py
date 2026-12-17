"""Hourly DAG that triggers the internal Spark pipeline API and verifies completion."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from urllib.request import Request, urlopen

from airflow.operators.python import PythonOperator

from airflow import DAG
from config.settings import get_settings

logger = logging.getLogger(__name__)


def trigger_pipeline() -> None:
    """Send POST /run request to the pipeline API service."""
    settings = get_settings()
    req = Request(f"{settings.pipeline_api_url}/run", method="POST")
    with urlopen(req, timeout=20) as response:
        if response.status >= 300:
            raise RuntimeError(response.read().decode("utf-8"))
    logger.info("Triggered Spark pipeline via %s", settings.pipeline_api_url)


def wait_for_pipeline() -> None:
    """Poll pipeline API /health until completion or failure."""
    settings = get_settings()
    health_url = f"{settings.pipeline_api_url}/health"
    for _ in range(60):
        with urlopen(health_url, timeout=10) as response:
            state = json.load(response)
        if state["status"] == "success":
            logger.info("Pipeline completed successfully")
            return
        if state["status"] == "failed":
            raise RuntimeError(state.get("error"))
        time.sleep(10)
    raise TimeoutError("Spark pipeline did not finish in 10 minutes")


with DAG(
    "hourly_greenhouse_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    default_args={"retries": 2},
    tags=["smart-greenhouse"],
) as dag:
    trigger = PythonOperator(
        task_id="trigger_spark_hudi_processing",
        python_callable=trigger_pipeline,
    )
    verify = PythonOperator(
        task_id="verify_gold_outputs",
        python_callable=wait_for_pipeline,
    )
    trigger >> verify
