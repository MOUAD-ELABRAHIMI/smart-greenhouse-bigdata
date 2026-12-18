"""Unit tests for the shared greenhouse event validation contract."""

from __future__ import annotations

import pytest

from ingestion.schemas.event import validate_event


def _sample_event(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "event_id": "1",
        "greenhouse_id": "serre_01",
        "sensor_id": "serre_01_soil_moisture",
        "sensor_type": "soil_moisture",
        "value": 42.0,
        "unit": "percent",
        "timestamp": "2026-12-14T10:30:00Z",
    }
    base.update(overrides)
    return base


def test_valid_event_is_accepted() -> None:
    """Ensure a conforming event passes validation unchanged."""
    event = _sample_event()
    assert validate_event(event)["event_id"] == "1"


def test_invalid_unit_is_rejected() -> None:
    """Ensure mismatched sensor units raise a ValueError."""
    with pytest.raises(ValueError, match="unit"):
        validate_event(_sample_event(unit="C"))


def test_missing_required_field_is_rejected() -> None:
    """Ensure missing required fields raise a ValueError."""
    event = _sample_event()
    del event["timestamp"]
    with pytest.raises(ValueError, match="missing fields"):
        validate_event(event)


def test_unsupported_sensor_type_is_rejected() -> None:
    """Ensure unknown sensor types are rejected."""
    with pytest.raises(ValueError, match="unsupported sensor_type"):
        validate_event(_sample_event(sensor_type="co2"))


def test_boolean_value_is_rejected() -> None:
    """Ensure boolean values are not accepted as numeric measurements."""
    with pytest.raises(ValueError, match="numeric"):
        validate_event(_sample_event(value=True))


def test_invalid_timestamp_is_rejected() -> None:
    """Ensure malformed timestamps raise a ValueError."""
    with pytest.raises(ValueError):
        validate_event(_sample_event(timestamp="not-a-timestamp"))


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_value_is_rejected(bad_value: float) -> None:
    """Ensure NaN and Infinity values are rejected."""
    with pytest.raises(ValueError, match="finite"):
        validate_event(_sample_event(value=bad_value))


@pytest.mark.parametrize("field", ["event_id", "greenhouse_id", "sensor_id"])
def test_empty_identifier_is_rejected(field: str) -> None:
    """Ensure empty string identifiers are rejected."""
    with pytest.raises(ValueError, match="non-empty"):
        validate_event(_sample_event(**{field: "   "}))
