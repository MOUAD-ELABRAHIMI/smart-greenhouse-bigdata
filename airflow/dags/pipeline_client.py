"""Shared client helpers for Smart Greenhouse Airflow DAGs."""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

DEFAULT_API_URL = os.getenv("PIPELINE_API_URL", "http://pipeline-api:8000")

logger = logging.getLogger(__name__)


def check_health(base_url: str = DEFAULT_API_URL) -> dict[str, Any]:
    """Verify that the internal Spark pipeline API is reachable."""
    with urlopen(f"{base_url}/health", timeout=10) as resp:
        if resp.status >= 300:
            raise RuntimeError(f"Health check failed with HTTP {resp.status}")
        state = json.load(resp)
    logger.info("Pipeline API health OK (%s): %s", base_url, state)
    return state


def trigger_spark_job(job_type: str, ti: Any, base_url: str = DEFAULT_API_URL) -> dict[str, Any]:
    """Trigger the Spark pipeline API and push run metadata to XCom."""
    before_state = check_health(base_url)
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


def fetch_weather_xcom(ti: Any, city: str = "Tiznit,MA") -> dict[str, Any]:
    """Fetch external weather context (or local fallback) and push it to XCom."""
    api_key = os.getenv("OPENWEATHER_API_KEY", "").strip()
    if api_key:
        url = (
            "https://api.openweathermap.org/data/2.5/weather"
            f"?q={quote(city)}&appid={quote(api_key)}&units=metric"
        )
        with urlopen(url, timeout=10) as resp:
            payload = json.load(resp)
        weather_summary = {
            "source": "openweathermap",
            "city": city,
            "temp_c": payload.get("main", {}).get("temp"),
            "humidity_pct": payload.get("main", {}).get("humidity"),
        }
    else:
        weather_summary = {
            "source": "fallback_local",
            "city": city,
            "temp_c": 22.5,
            "humidity_pct": 55.0,
        }

    ti.xcom_push(key="weather_summary", value=weather_summary)
    logger.info("Pushed weather_summary to XCom: %s", weather_summary)
    return weather_summary


def consume_weather_xcom(ti: Any, source_task_id: str = "fetch_weather_context") -> dict[str, Any]:
    """Pull weather_summary from XCom and log it for downstream traceability."""
    weather = ti.xcom_pull(task_ids=source_task_id, key="weather_summary")
    if not weather:
        raise ValueError(f"Missing weather_summary in XCom from task '{source_task_id}'")
    logger.info("Pulled weather_summary from XCom (%s): %s", source_task_id, weather)
    return weather


def _count_valid_json_rows(
    folder: Path,
    required_keys: tuple[str, ...] = ("greenhouse_id",),
) -> tuple[int, int]:
    """Validate JSON/NDJSON files in a Gold folder and return (file_count, row_count)."""
    json_files = sorted(folder.glob("*.json"))
    row_count = 0
    for file_path in json_files:
        for line_num, raw_line in enumerate(
            file_path.read_text(encoding="utf-8").splitlines(), start=1
        ):
            if not raw_line.strip():
                continue
            record = json.loads(raw_line)
            if not isinstance(record, dict) or any(k not in record for k in required_keys):
                raise ValueError(f"Invalid record in {file_path}:{line_num}")
            row_count += 1
    return len(json_files), row_count


def check_gold_quality(gold_dir: str = "/data/gold") -> dict[str, Any]:
    """Validate Gold-layer outputs under /data/gold (greenhouse_hourly, alerts, predictions)."""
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

    for optional_folder in ("alerts", "predictions"):
        folder = base_path / optional_folder
        if folder.exists():
            files, rows = _count_valid_json_rows(folder, required_keys=("greenhouse_id",))
            summary[optional_folder] = {"files": files, "rows": rows}
        else:
            summary[optional_folder] = {"files": 0, "rows": 0}

    logger.info("Gold quality check passed: %s", summary)
    return summary
