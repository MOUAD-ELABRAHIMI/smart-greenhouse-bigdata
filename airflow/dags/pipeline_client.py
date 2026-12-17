from datetime import timedelta
import json
import os
from pathlib import Path
import time
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

DEFAULT_API_URL = os.getenv("PIPELINE_API_URL", "http://pipeline-api:8000")


def check_health(base_url: str = DEFAULT_API_URL) -> dict:
    with urlopen(f"{base_url}/health", timeout=10) as resp:
        if resp.status >= 300:
            raise RuntimeError(f"Health check failed with HTTP {resp.status}")
        return json.load(resp)


def trigger_spark_job(job_type: str, ti, base_url: str = DEFAULT_API_URL) -> dict:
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
            raise RuntimeError(f"POST /run failed: {resp.read().decode('utf-8', errors='replace')}")
        body = resp.read().decode("utf-8", errors="replace")

    ti.xcom_push(key="prev_last_run", value=prev_last_run)
    ti.xcom_push(key="job_type", value=job_type)
    ti.xcom_push(key="trigger_response", value=body)
    return {"job_type": job_type, "prev_last_run": prev_last_run, "response": body}


def wait_for_completion(
    ti,
    max_attempts: int = 60,
    sleep_seconds: int = 10,
    base_url: str = DEFAULT_API_URL,
) -> dict:
    prev_last_run = ti.xcom_pull(task_ids=None, key="prev_last_run")
    job_type = ti.xcom_pull(task_ids=None, key="job_type")

    for attempt in range(1, max_attempts + 1):
        try:
            state = check_health(base_url)
        except URLError as exc:
            if attempt == max_attempts:
                raise RuntimeError(f"API unreachable after {max_attempts} attempts: {exc}") from exc
            time.sleep(sleep_seconds)
            continue

        status = state.get("status")
        current_last_run = state.get("last_run")

        if status == "failed":
            raise RuntimeError(f"Pipeline '{job_type}' failed: {state.get('error')}")

        if status == "success" and (current_last_run != prev_last_run or attempt > 1):
            ti.xcom_push(key="final_state", value=state)
            return state

        time.sleep(sleep_seconds)

    raise TimeoutError(f"Pipeline '{job_type}' did not finish within {max_attempts * sleep_seconds} seconds")


def fetch_weather_xcom(ti, city: str = "Tiznit,MA") -> dict:
    api_key = os.getenv("OPENWEATHER_API_KEY", "").strip()
    if api_key:
        url = (
            f"https://api.openweathermap.org/data/2.5/weather"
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
    return weather_summary


def consume_weather_xcom(ti, source_task_id: str = "fetch_weather_context") -> dict:
    weather = ti.xcom_pull(task_ids=source_task_id, key="weather_summary")
    if not weather:
        raise ValueError(f"Missing weather_summary in XCom from task '{source_task_id}'")
    print(f"Pulled weather from XCom ({source_task_id}): {weather}")
    return weather


def check_gold_quality(gold_dir: str = "/data/gold") -> dict:
    base_path = Path(gold_dir)
    hourly_dir = base_path / "greenhouse_hourly"
    if not hourly_dir.exists():
        raise FileNotFoundError(f"Missing Gold folder: {hourly_dir}")

    json_files = sorted(hourly_dir.glob("*.json"))
    if not json_files:
        raise ValueError(f"No .json files found in {hourly_dir}")

    row_count = 0
    for file_path in json_files:
        for line_num, raw_line in enumerate(file_path.read_text(encoding="utf-8").splitlines(), start=1):
            if not raw_line.strip():
                continue
            record = json.loads(raw_line)
            if not isinstance(record, dict) or "greenhouse_id" not in record or "hour" not in record:
                raise ValueError(f"Invalid record in {file_path}:{line_num}")
            row_count += 1

    if row_count == 0:
        raise ValueError(f"Gold folder {hourly_dir} contains zero valid rows")

    return {"gold_dir": str(base_path), "files": len(json_files), "rows": row_count}