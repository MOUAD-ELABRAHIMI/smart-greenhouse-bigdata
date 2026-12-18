"""Small internal API so Airflow can trigger the same Spark batch job."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import threading
import time

import boto3
from botocore.client import Config
from fastapi import Body, FastAPI, HTTPException
from kafka import KafkaProducer
from pydantic import BaseModel

from config.settings import configure_logging, get_settings
from ingestion.simulator.simulator import generate_events
from lakehouse.hudi.table_config import HUDI_VERSION

configure_logging()
logger = logging.getLogger(__name__)

app = FastAPI(title="Smart Greenhouse Pipeline API")
state: dict[str, str | None] = {"last_run": "never", "status": "idle", "error": None}


class RunRequest(BaseModel):
    """Optional payload specifying which Spark job to run."""

    job_type: str = "hourly"


def _spark_submit_cmd(script_path: str) -> list[str]:
    return [
        "spark-submit",
        "--master",
        os.getenv("SPARK_MASTER", "local[1]"),
        "--driver-memory",
        os.getenv("SPARK_DRIVER_MEMORY", "1g"),
        "--conf",
        "spark.sql.shuffle.partitions=2",
        "--packages",
        f"org.apache.hudi:hudi-spark3.5-bundle_2.12:{HUDI_VERSION}",
        script_path,
    ]


def run_job(job_type: str = "hourly") -> None:
    """Execute the requested Spark Hudi pipeline subprocess and update job state."""
    state.update(status="running", error=None)
    scripts = (
        [
            "/opt/smart-greenhouse/spark/ml/train_model.py",
            "/opt/smart-greenhouse/lakehouse/hudi/inspect_tables.py",
        ]
        if job_type == "daily_ml"
        else ["/opt/smart-greenhouse/spark/transformations/process_batch.py"]
    )
    try:
        for script_path in scripts:
            subprocess.run(_spark_submit_cmd(script_path), check=True)
        state.update(status="success", last_run="completed")
        logger.info("Spark job '%s' completed successfully", job_type)
    except Exception as exc:
        state.update(status="failed", error=str(exc))
        logger.exception("Spark job '%s' failed", job_type)


@app.get("/health")
def health() -> dict[str, str | None]:
    """Return current pipeline execution status."""
    return state


@app.post("/ingest")
def ingest() -> dict[str, int]:
    """Publish a simulated batch of sensor events to Kafka and verify MinIO Bronze."""
    settings = get_settings()
    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    sent = 0
    try:
        for event in generate_events(greenhouses=3, events=10):
            producer.send(
                settings.kafka_topic_sensor_measurements,
                key=event["greenhouse_id"],
                value=event,
            )
            sent += 1
        producer.flush(timeout=15)
    finally:
        producer.close()

    s3 = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    bronze_objects = 0
    for _ in range(15):
        resp = s3.list_objects_v2(Bucket=settings.minio_bucket, Prefix="bronze/")
        bronze_objects = sum(
            1 for obj in resp.get("Contents", []) if obj["Key"].endswith(".jsonl")
        )
        if bronze_objects > 0:
            break
        time.sleep(1)

    if bronze_objects == 0:
        raise HTTPException(status_code=503, detail="No Bronze JSONL objects found in MinIO")

    logger.info("Ingested %d events to Kafka; MinIO bronze_objects=%d", sent, bronze_objects)
    return {"ingested_events": sent, "bronze_objects": bronze_objects}


@app.post("/run")
def run(payload: RunRequest | None = Body(default=None)) -> dict[str, object]:
    """Trigger the Spark batch pipeline asynchronously if idle."""
    if state["status"] == "running":
        raise HTTPException(status_code=409, detail="pipeline already running")
    job_type = payload.job_type if payload else "hourly"
    threading.Thread(target=run_job, args=(job_type,), daemon=True).start()
    return {"accepted": True, "job_type": job_type}
