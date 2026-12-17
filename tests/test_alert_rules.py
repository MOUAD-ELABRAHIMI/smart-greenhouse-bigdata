"""Unit tests for YAML alert rule loading, threshold evaluation, and sensor silence."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from spark.streaming.alert_rules import (
    detect_silent_sensors,
    evaluate_reading,
    load_alert_config,
)


def test_load_alert_config_contains_expected_rules() -> None:
    """Verify YAML alert configuration loads threshold and silence rules."""
    cfg = load_alert_config()
    rule_ids = {r.rule_id for r in cfg.thresholds}
    assert {"SOIL_MOISTURE_LOW", "TEMP_HIGH", "TEMP_LOW", "HUMIDITY_HIGH"} <= rule_ids
    assert cfg.silence.rule_id == "SENSOR_SILENCE"
    assert cfg.silence.timeout_seconds == 120


def test_evaluate_reading_triggers_expected_thresholds() -> None:
    """Verify raw threshold checks catch low soil moisture, heat spikes, cold, and humidity."""
    cfg = load_alert_config()

    low_soil = evaluate_reading("soil_moisture", 8.0, cfg.thresholds)
    assert [r.rule_id for r in low_soil] == ["SOIL_MOISTURE_LOW"]

    heat = evaluate_reading("temperature", 41.5, cfg.thresholds)
    assert [r.rule_id for r in heat] == ["TEMP_HIGH"]

    cold = evaluate_reading("temperature", 5.0, cfg.thresholds)
    assert [r.rule_id for r in cold] == ["TEMP_LOW"]

    humid = evaluate_reading("air_humidity", 95.0, cfg.thresholds)
    assert [r.rule_id for r in humid] == ["HUMIDITY_HIGH"]

    normal = evaluate_reading("temperature", 24.0, cfg.thresholds)
    assert normal == []


def test_detect_silent_sensors_flags_stale_sensors_only() -> None:
    """Verify sensors exceeding timeout_seconds produce SENSOR_SILENCE alerts."""
    cfg = load_alert_config()
    now = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)
    last_seen = {
        ("serre_01", "serre_01_temperature"): now - timedelta(seconds=180),
        ("serre_02", "serre_02_temperature"): now - timedelta(seconds=30),
    }

    alerts = detect_silent_sensors(last_seen, now, cfg.silence)
    assert len(alerts) == 1
    assert alerts[0]["greenhouse_id"] == "serre_01"
    assert alerts[0]["rule_id"] == "SENSOR_SILENCE"
    assert alerts[0]["value"] == 180.0
