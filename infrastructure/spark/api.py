"""Small internal API so Airflow can trigger the same Spark batch job."""

from __future__ import annotations

import logging
import os
import subprocess
import threading

from fastapi import Body, FastAPI, HTTPException
from pydantic import BaseModel

from config.settings import configure_logging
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
        os.getenv("SPARK_MASTER", "local[2]"),
        "--driver-memory",
        os.getenv("SPARK_DRIVER_MEMORY", "1536m"),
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


@app.post("/run")
def run(payload: RunRequest | None = Body(default=None)) -> dict[str, object]:
    """Trigger the Spark batch pipeline asynchronously if idle."""
    if state["status"] == "running":
        raise HTTPException(status_code=409, detail="pipeline already running")
    job_type = payload.job_type if payload else "hourly"
    threading.Thread(target=run_job, args=(job_type,), daemon=True).start()
    return {"accepted": True, "job_type": job_type}
