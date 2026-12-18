"""Lightweight HTTP JSON adapter serving /data/gold Spark exports for Grafana."""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

GOLD_DIR = Path(os.getenv("GOLD_DIR", "/data/gold"))
PORT = int(os.getenv("GOLD_API_PORT", "8001"))


def load_json_rows(folder_name: str) -> list[dict[str, Any]]:
    """Read JSON arrays, objects, or NDJSON files from a Gold subfolder."""
    folder = GOLD_DIR / folder_name
    if not folder.exists():
        return []

    rows: list[dict[str, Any]] = []
    for file_path in sorted(folder.glob("*.json")):
        raw_text = file_path.read_text(encoding="utf-8", errors="replace").strip()
        if not raw_text:
            continue
        try:
            payload = json.loads(raw_text)
        except json.JSONDecodeError:
            payload = None

        if isinstance(payload, list):
            rows.extend(item for item in payload if isinstance(item, dict))
            continue
        if isinstance(payload, dict):
            rows.append(payload)
            continue

        for line in raw_text.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
                if isinstance(item, dict):
                    rows.append(item)
            except json.JSONDecodeError:
                continue
    return rows


def get_hourly_rows(greenhouse_id: str | None = None) -> list[dict[str, Any]]:
    """Return greenhouse_hourly rows sorted by hour and optionally filtered."""
    rows = load_json_rows("greenhouse_hourly")
    if greenhouse_id and greenhouse_id not in ("All", "$__all"):
        rows = [r for r in rows if r.get("greenhouse_id") == greenhouse_id]
    return sorted(rows, key=lambda r: (str(r.get("hour", "")), str(r.get("greenhouse_id", ""))))


def get_latest_rows() -> list[dict[str, Any]]:
    """Return the latest hourly measurement per greenhouse_id."""
    latest: dict[str, dict[str, Any]] = {}
    for row in get_hourly_rows():
        gid = row.get("greenhouse_id")
        if gid:
            latest[str(gid)] = row
    return [latest[k] for k in sorted(latest)]


def get_alerts_rows() -> list[dict[str, Any]]:
    """Combine alerts from alerts/ and alerts_batch/."""
    combined: list[dict[str, Any]] = []
    for folder in ("alerts", "alerts_batch"):
        for row in load_json_rows(folder):
            item = dict(row)
            item.setdefault("source", folder)
            combined.append(item)
    return sorted(combined, key=lambda r: str(r.get("hour", "")), reverse=True)


def get_summary_rows() -> list[dict[str, Any]]:
    """Compute top-level KPI metrics from the latest Gold data."""
    latest = get_latest_rows()
    temps = [float(r["temperature"]) for r in latest if r.get("temperature") is not None]
    soils = [float(r["soil_moisture"]) for r in latest if r.get("soil_moisture") is not None]
    alerts = get_alerts_rows()

    return [
        {
            "active_greenhouses": len(latest),
            "avg_temperature": round(sum(temps) / len(temps), 2) if temps else None,
            "avg_soil_moisture": round(sum(soils) / len(soils), 2) if soils else None,
            "alert_count": len(alerts),
        }
    ]


class GoldApiHandler(BaseHTTPRequestHandler):
    """Serve Gold JSON endpoints for Grafana Infinity datasource."""

    def _send_json(self, payload: Any, status: int = 200) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        gid = params.get("greenhouse_id", [None])[0]

        routes = {
            "/health": lambda: {"status": "ok", "gold_dir": str(GOLD_DIR)},
            "/summary": get_summary_rows,
            "/latest": get_latest_rows,
            "/hourly": lambda: get_hourly_rows(gid),
            "/alerts": get_alerts_rows,
            "/predictions": lambda: sorted(
                load_json_rows("predictions"),
                key=lambda r: str(r.get("greenhouse_id", "")),
            ),
            "/model_metrics": lambda: load_json_rows("model_metrics"),
        }
        handler = routes.get(parsed.path)
        if handler is None:
            self._send_json({"error": "Not found"}, status=404)
            return
        self._send_json(handler())

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


def main() -> None:
    """Start the Gold API HTTP server."""
    server = ThreadingHTTPServer(("0.0.0.0", PORT), GoldApiHandler)
    print(f"Serving Gold data from {GOLD_DIR} on :{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
