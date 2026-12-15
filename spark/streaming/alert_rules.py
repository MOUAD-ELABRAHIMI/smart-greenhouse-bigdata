"""YAML-backed alert rule definitions and evaluation helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

DEFAULT_RULES_PATH = Path(__file__).resolve().parents[2] / "config" / "alert_rules.yml"


@dataclass(frozen=True)
class ThresholdRule:
    """Single numeric threshold rule for a sensor type."""

    rule_id: str
    sensor_type: str
    operator: str
    threshold: float
    severity: str
    alert_type: str


@dataclass(frozen=True)
class SilenceRule:
    """Rule detecting silent sensors that stopped reporting within timeout_seconds."""

    rule_id: str
    alert_type: str
    severity: str
    timeout_seconds: int


@dataclass(frozen=True)
class AlertConfig:
    """Loaded threshold and sensor-silence alert configuration."""

    thresholds: tuple[ThresholdRule, ...]
    silence: SilenceRule


def load_alert_config(path: str | Path | None = None) -> AlertConfig:
    """Load threshold and silence rules from a YAML configuration file."""
    target = Path(path) if path is not None else DEFAULT_RULES_PATH
    raw = yaml.safe_load(target.read_text(encoding="utf-8"))
    thresholds = tuple(
        ThresholdRule(
            rule_id=item["rule_id"],
            sensor_type=item["sensor_type"],
            operator=item["operator"],
            threshold=float(item["threshold"]),
            severity=item["severity"],
            alert_type=item["alert_type"],
        )
        for item in raw.get("rules", [])
    )
    silence_raw = raw["sensor_silence"]
    silence = SilenceRule(
        rule_id=silence_raw["rule_id"],
        alert_type=silence_raw["alert_type"],
        severity=silence_raw["severity"],
        timeout_seconds=int(silence_raw["timeout_seconds"]),
    )
    return AlertConfig(thresholds=thresholds, silence=silence)


def evaluate_reading(
    sensor_type: str,
    value: float,
    rules: tuple[ThresholdRule, ...],
) -> list[ThresholdRule]:
    """Return all threshold rules violated by a single sensor reading."""
    triggered: list[ThresholdRule] = []
    for rule in rules:
        if rule.sensor_type != sensor_type:
            continue
        if rule.operator == "lt" and value < rule.threshold:
            triggered.append(rule)
        elif rule.operator == "gt" and value > rule.threshold:
            triggered.append(rule)
    return triggered


def detect_silent_sensors(
    last_seen: dict[tuple[str, str], datetime],
    reference_time: datetime,
    silence_rule: SilenceRule,
) -> list[dict[str, Any]]:
    """Return alert payloads for sensors silent longer than timeout_seconds."""
    alerts: list[dict[str, Any]] = []
    for (greenhouse_id, sensor_id), seen_ts in sorted(last_seen.items()):
        age_seconds = (reference_time - seen_ts).total_seconds()
        if age_seconds > silence_rule.timeout_seconds:
            sensor_type = sensor_id.replace(f"{greenhouse_id}_", "", 1)
            alerts.append(
                {
                    "greenhouse_id": greenhouse_id,
                    "sensor_id": sensor_id,
                    "sensor_type": sensor_type,
                    "rule_id": silence_rule.rule_id,
                    "alert_type": silence_rule.alert_type,
                    "severity": silence_rule.severity,
                    "value": round(age_seconds, 1),
                    "threshold": float(silence_rule.timeout_seconds),
                    "event_ts": reference_time,
                }
            )
    return alerts
