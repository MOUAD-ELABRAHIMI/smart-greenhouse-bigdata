"""Shared client helpers for Smart Greenhouse Airflow DAGs."""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen

DEFAULT_API_URL = os.getenv("PIPELINE_API_URL", "http://pipeline-api:8000")

logger = logging.getLogger(__name__)


def check_health(base_url: str = DEFAULT_API_URL) -> dict[str, Any]:
    """Fetch current execution state from the internal Spark pipeline API."""
    with urlopen(f"{base_url}/health", timeout=10) as resp:
        if resp.status >= 300:
            raise RuntimeError(f"Health check failed with HTTP {resp.status}")
        state = json.load(resp)
    logger.info("Pipeline API state (%s): %s", base_url, state)
    return state


def trigger_ingestion(base_url: str = DEFAULT_API_URL) -> dict[str, Any]:
    """Trigger simulated sensor ingestion into Kafka and verify MinIO Bronze."""
    req = Request(f"{base_url}/ingest", method="POST")
    with urlopen(req, timeout=30) as resp:
        if resp.status >= 300:
            raise RuntimeError(
                f"POST /ingest failed: {resp.read().decode('utf-8', errors='replace')}"
            )
        result = json.load(resp)
    logger.info("Ingestion triggered via %s/ingest: %s", base_url, result)
    return result


def trigger_spark_job(
    job_type: str,
    ti: Any,
    base_url: str = DEFAULT_API_URL,
    wait_if_running_attempts: int = 30,
    wait_sleep_seconds: int = 10,
) -> dict[str, Any]:
    """Wait until pipeline-api is idle, trigger POST /run, and push run metadata to XCom."""
    before_state = check_health(base_url)
    for attempt in range(1, wait_if_running_attempts + 1):
        if before_state.get("status") != "running":
            break
        logger.info(
            "Pipeline API busy (attempt %d/%d), waiting %ds before triggering '%s'",
            attempt,
            wait_if_running_attempts,
            wait_sleep_seconds,
            job_type,
        )
        time.sleep(wait_sleep_seconds)
        before_state = check_health(base_url)
    else:
        raise TimeoutError(
            f"Pipeline API remained busy after {wait_if_running_attempts * wait_sleep_seconds}s"
        )

    prev_last_run = before_state.get("last_run")

    payload = json.dumps({"job_type": job_type}).encode("utf-8")
    req = Request(
        f"{base_url}/run",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(req, timeout=20) as resp:
        if resp.status >= 300:
            raise RuntimeError(
                f"POST /run failed: {resp.read().decode('utf-8', errors='replace')}"
            )
        body = resp.read().decode("utf-8", errors="replace")

    ti.xcom_push(key="prev_last_run", value=prev_last_run)
    ti.xcom_push(key="job_type", value=job_type)
    ti.xcom_push(key="trigger_response", value=body)
    logger.info("Triggered Spark job '%s' via %s/run: %s", job_type, base_url, body)
    return {"job_type": job_type, "prev_last_run": prev_last_run, "response": body}


def wait_for_completion(
    ti: Any,
    trigger_task_id: str,
    max_attempts: int = 60,
    sleep_seconds: int = 10,
    base_url: str = DEFAULT_API_URL,
) -> dict[str, Any]:
    """Poll pipeline API /health until the triggered Spark job succeeds or fails."""
    prev_last_run = ti.xcom_pull(task_ids=trigger_task_id, key="prev_last_run")
    job_type = ti.xcom_pull(task_ids=trigger_task_id, key="job_type")
    logger.info(
        "Waiting for Spark job '%s' (triggered by '%s', prev_last_run=%s)",
        job_type,
        trigger_task_id,
        prev_last_run,
    )

    for attempt in range(1, max_attempts + 1):
        try:
            state = check_health(base_url)
        except URLError as exc:
            if attempt == max_attempts:
                raise RuntimeError(
                    f"API unreachable after {max_attempts} attempts: {exc}"
                ) from exc
            logger.warning(
                "Attempt %d/%d: API unreachable (%s), retrying in %ds",
                attempt,
                max_attempts,
                exc,
                sleep_seconds,
            )
            time.sleep(sleep_seconds)
            continue

        status = state.get("status")
        current_last_run = state.get("last_run")

        if status == "failed":
            raise RuntimeError(f"Pipeline '{job_type}' failed: {state.get('error')}")

        if status == "success" and (current_last_run != prev_last_run or attempt > 1):
            ti.xcom_push(key="final_state", value=state)
            logger.info("Spark job '%s' completed successfully: %s", job_type, state)
            return state

        logger.info("Attempt %d/%d: status=%s", attempt, max_attempts, status)
        time.sleep(sleep_seconds)

    raise TimeoutError(
        f"Pipeline '{job_type}' did not finish within {max_attempts * sleep_seconds} seconds"
    )


def _count_valid_json_rows(
    folder: Path,
    required_keys: tuple[str, ...] = ("greenhouse_id",),
) -> tuple[int, int]:
    """Validate JSON or NDJSON files in a Gold folder and return (file_count, row_count)."""
    json_files = sorted(folder.glob("*.json"))
    row_count = 0
    for file_path in json_files:
        raw_text = file_path.read_text(encoding="utf-8").strip()
        if not raw_text:
            continue
        try:
            payload = json.loads(raw_text)
        except json.JSONDecodeError:
            payload = None

        if isinstance(payload, list):
            for idx, record in enumerate(payload, start=1):
                if not isinstance(record, dict) or any(k not in record for k in required_keys):
                    raise ValueError(f"Invalid record in {file_path}[{idx}]")
                row_count += 1
            continue
        if isinstance(payload, dict):
            if any(k not in payload for k in required_keys):
                raise ValueError(f"Invalid record in {file_path}")
            row_count += 1
            continue

        for line_num, raw_line in enumerate(raw_text.splitlines(), start=1):
            if not raw_line.strip():
                continue
            record = json.loads(raw_line)
            if not isinstance(record, dict) or any(k not in record for k in required_keys):
                raise ValueError(f"Invalid record in {file_path}:{line_num}")
            row_count += 1
    return len(json_files), row_count


def check_gold_quality(gold_dir: str = "/data/gold") -> dict[str, Any]:
    """Validate Gold-layer exports under /data/gold for the dashboard."""
    base_path = Path(gold_dir)
    hourly_dir = base_path / "greenhouse_hourly"
    if not hourly_dir.exists():
        raise FileNotFoundError(f"Missing Gold folder: {hourly_dir}")

    hourly_files, hourly_rows = _count_valid_json_rows(
        hourly_dir, required_keys=("greenhouse_id", "hour")
    )
    if hourly_files == 0:
        raise ValueError(f"No .json files found in {hourly_dir}")
    if hourly_rows == 0:
        raise ValueError(f"Gold folder {hourly_dir} contains zero valid rows")

    summary: dict[str, Any] = {
        "gold_dir": str(base_path),
        "greenhouse_hourly": {"files": hourly_files, "rows": hourly_rows},
    }

    for optional_folder in ("alerts", "alerts_batch", "predictions"):
        folder = base_path / optional_folder
        if folder.exists():
            files, rows = _count_valid_json_rows(folder, required_keys=("greenhouse_id",))
            summary[optional_folder] = {"files": files, "rows": rows}
        else:
            summary[optional_folder] = {"files": 0, "rows": 0}

    logger.info("Gold quality check passed: %s", summary)
    return summary


def check_daily_ml_quality(gold_dir: str = "/data/gold") -> dict[str, Any]:
    """Validate Gold outputs plus required daily MLlib predictions and model_metrics."""
    summary = check_gold_quality(gold_dir=gold_dir)
    base_path = Path(gold_dir)

    predictions = summary.get("predictions", {})
    if predictions.get("rows", 0) == 0:
        raise ValueError(f"Daily ML check failed: no predictions rows in {base_path / 'predictions'}")

    metrics_dir = base_path / "model_metrics"
    if not metrics_dir.exists():
        raise FileNotFoundError(f"Missing Gold ML metrics folder: {metrics_dir}")
    metrics_files, metrics_rows = _count_valid_json_rows(
        metrics_dir, required_keys=("rmse", "mae", "r2")
    )
    if metrics_files == 0 or metrics_rows == 0:
        raise ValueError(f"Daily ML check failed: no valid model_metrics rows in {metrics_dir}")

    summary["model_metrics"] = {"files": metrics_files, "rows": metrics_rows}
    logger.info("Daily ML Gold quality check passed: %s", summary)
    return summary
