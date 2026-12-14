"""Unit tests for the shared greenhouse event validation contract."""

from __future__ import annotations

import pytest

from ingestion.schemas.event import validate_event


def test_valid_event_is_accepted() -> None:
    """Ensure a conforming event passes validation unchanged."""
    event = {
        "event_id": "1",
        "greenhouse_id": "serre_01",
        "sensor_id": "s1",
        "sensor_type": "soil_moisture",
        "value": 42.0,
        "unit": "percent",
        "timestamp": "2026-12-09T10:30:00Z",
    }
    assert validate_event(event)["event_id"] == "1"


def test_invalid_unit_is_rejected() -> None:
    """Ensure mismatched sensor units raise a ValueError."""
    event = {
        "event_id": "1",
        "greenhouse_id": "serre_01",
        "sensor_id": "s1",
        "sensor_type": "soil_moisture",
        "value": 42.0,
        "unit": "C",
        "timestamp": "2026-12-09T10:30:00Z",
    }
    with pytest.raises(ValueError):
        validate_event(event)
