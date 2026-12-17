"""Small internal API so Airflow can trigger the same Spark batch job."""

from __future__ import annotations

import logging
import os
import subprocess
import threading

from fastapi import FastAPI, HTTPException

from config.settings import configure_logging
from lakehouse.hudi.table_config import HUDI_VERSION

configure_logging()
logger = logging.getLogger(__name__)

app = FastAPI(title="Smart Greenhouse Pipeline API")
state: dict[str, str | None] = {"last_run": "never", "status": "idle", "error": None}


def run_job() -> None:
    """Execute the Spark Hudi batch pipeline subprocess and update job state."""
    state.update(status="running", error=None)
    cmd = [
        "spark-submit",
        "--master",
        os.getenv("SPARK_MASTER", "local[2]"),
        "--driver-memory",
        os.getenv("SPARK_DRIVER_MEMORY", "1536m"),
        "--conf",
        "spark.sql.shuffle.partitions=2",
        "--packages",
        f"org.apache.hudi:hudi-spark3.5-bundle_2.12:{HUDI_VERSION}",
        "/opt/smart-greenhouse/spark/transformations/process_batch.py",
    ]
    try:
        subprocess.run(cmd, check=True)
        state.update(status="success", last_run="completed")
        logger.info("Spark batch job completed successfully")
    except Exception as exc:
        state.update(status="failed", error=str(exc))
        logger.exception("Spark batch job failed")


@app.get("/health")
def health() -> dict[str, str | None]:
    """Return current pipeline execution status."""
    return state


@app.post("/run")
def run() -> dict[str, bool]:
    """Trigger the Spark batch pipeline asynchronously if idle."""
    if state["status"] == "running":
        raise HTTPException(status_code=409, detail="pipeline already running")
    threading.Thread(target=run_job, daemon=True).start()
    return {"accepted": True}
