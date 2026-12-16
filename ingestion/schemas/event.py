"""Shared sensor-event validation used by producers and Bronze ingestion."""

from __future__ import annotations

from datetime import datetime
from typing import Any

REQUIRED_FIELDS: frozenset[str] = frozenset(
    {
        "event_id",
        "greenhouse_id",
        "sensor_id",
        "sensor_type",
        "value",
        "unit",
        "timestamp",
    }
)

SENSOR_UNITS: dict[str, str] = {
    "temperature": "C",
    "air_humidity": "percent",
    "soil_moisture": "percent",
    "light_intensity": "lux",
}


def validate_event(event: dict[str, Any]) -> dict[str, Any]:
    """Validate sensor event fields, units, numeric value, and ISO-8601 timestamp."""
    missing = REQUIRED_FIELDS - event.keys()
    if missing:
        raise ValueError(f"missing fields: {sorted(missing)}")
    if event["sensor_type"] not in SENSOR_UNITS:
        raise ValueError(f"unsupported sensor_type: {event['sensor_type']}")
    if event["unit"] != SENSOR_UNITS[event["sensor_type"]]:
        raise ValueError("unit does not match sensor_type")
    if isinstance(event["value"], bool) or not isinstance(event["value"], (int, float)):
        raise ValueError("value must be numeric")
    datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
    return event
