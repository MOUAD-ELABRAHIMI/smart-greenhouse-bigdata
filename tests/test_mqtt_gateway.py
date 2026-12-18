"""Unit tests for the MQTT-to-Kafka gateway mapping and DLQ routing."""

from __future__ import annotations

import json
from typing import Any

import pytest

from ingestion.gateway.mqtt_to_kafka import MqttKafkaGateway, parse_mqtt_topic


class _FakeFuture:
    def get(self, timeout: float = 10) -> None:
        return None


class _FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, dict[str, Any]]] = []

    def send(self, topic: str, key: str, value: dict[str, Any]) -> _FakeFuture:
        self.sent.append((topic, key, value))
        return _FakeFuture()


def test_parse_mqtt_topic_valid_and_invalid() -> None:
    """Verify MQTT topic parser extracts greenhouse and sensor or rejects bad topics."""
    assert parse_mqtt_topic("serres/serre_01/capteurs/temperature") == (
        "serre_01",
        "temperature",
    )
    with pytest.raises(ValueError):
        parse_mqtt_topic("invalid/topic")


def test_gateway_forwards_valid_message_to_mesures_serre() -> None:
    """Verify valid MQTT messages are routed to `mesures_serre` keyed by greenhouse_id."""
    producer = _FakeProducer()
    gateway = MqttKafkaGateway(producer=producer)
    payload = json.dumps(
        {
            "event_id": "evt-1",
            "greenhouse_id": "serre_02",
            "sensor_id": "serre_02_soil_moisture",
            "sensor_type": "soil_moisture",
            "value": 36.5,
            "unit": "percent",
            "timestamp": "2026-12-14T12:00:00Z",
        }
    ).encode()

    ok = gateway.process_message("serres/serre_02/capteurs/soil_moisture", payload)
    assert ok is True
    assert gateway.forwarded_count == 1
    assert producer.sent[0][0] == "mesures_serre"
    assert producer.sent[0][1] == "serre_02"


def test_gateway_routes_invalid_payloads_to_dlq() -> None:
    """Verify malformed JSON, unit mismatches, and topic mismatches go to DLQ."""
    producer = _FakeProducer()
    gateway = MqttKafkaGateway(producer=producer)

    assert gateway.process_message("serres/serre_01/capteurs/temperature", b"{bad-json") is False
    bad_unit = json.dumps(
        {
            "event_id": "evt-2",
            "sensor_id": "s1",
            "value": 20.0,
            "unit": "lux",
            "timestamp": "2026-12-14T12:00:00Z",
        }
    )
    assert gateway.process_message("serres/serre_01/capteurs/temperature", bad_unit) is False
    mismatch = json.dumps(
        {
            "event_id": "evt-3",
            "greenhouse_id": "serre_03",
            "sensor_id": "s1",
            "sensor_type": "temperature",
            "value": 20.0,
            "unit": "C",
            "timestamp": "2026-12-14T12:00:00Z",
        }
    )
    assert gateway.process_message("serres/serre_01/capteurs/temperature", mismatch) is False

    assert gateway.dlq_count == 3
    assert all(item[0] == "mesures_serre_dlq" for item in producer.sent)
