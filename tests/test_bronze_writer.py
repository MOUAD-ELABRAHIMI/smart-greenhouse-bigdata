"""Unit tests for the continuous Bronze micro-batch writer."""

from __future__ import annotations

import json

import pytest

from lakehouse.bronze.bronze_writer import build_bronze_record, flush_micro_batch


class _FakeS3:
    def __init__(self) -> None:
        self.objects: list[tuple[str, str, bytes]] = []

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
        self.objects.append((Bucket, Key, Body))


def test_build_bronze_record_preserves_raw_payload_and_kafka_metadata() -> None:
    """Verify Bronze envelope includes original payload and Kafka provenance metadata."""
    raw = json.dumps(
        {
            "event_id": "evt-10",
            "greenhouse_id": "serre_01",
            "sensor_id": "serre_01_temperature",
            "sensor_type": "temperature",
            "value": 24.5,
            "unit": "C",
            "timestamp": "2026-12-15T12:00:00Z",
        }
    ).encode()

    record = build_bronze_record(
        raw_value=raw,
        topic="mesures_serre",
        partition=2,
        offset=42,
        kafka_timestamp_ms=1797336000000,
        key=b"serre_01",
    )

    assert record.event_date == "2026-12-15"
    assert record.payload["raw_payload"] == raw.decode("utf-8")
    assert record.payload["kafka_metadata"]["topic"] == "mesures_serre"
    assert record.payload["kafka_metadata"]["partition"] == 2
    assert record.payload["kafka_metadata"]["offset"] == 42
    assert record.payload["kafka_metadata"]["key"] == "serre_01"


def test_build_bronze_record_rejects_invalid_event() -> None:
    """Verify invalid schema payloads raise ValueError before Bronze write."""
    bad = json.dumps({"event_id": "1", "value": "bad"}).encode()
    with pytest.raises(ValueError):
        build_bronze_record(bad, "mesures_serre", 0, 1, None)


def test_flush_micro_batch_groups_by_event_date_into_consolidated_files() -> None:
    """Verify multiple records per date are written into one consolidated JSONL file."""
    s3 = _FakeS3()
    r1 = build_bronze_record(
        json.dumps(
            {
                "event_id": "e1",
                "greenhouse_id": "serre_01",
                "sensor_id": "s1",
                "sensor_type": "temperature",
                "value": 22.0,
                "unit": "C",
                "timestamp": "2026-12-15T10:00:00Z",
            }
        ),
        "mesures_serre",
        0,
        10,
        None,
    )
    r2 = build_bronze_record(
        json.dumps(
            {
                "event_id": "e2",
                "greenhouse_id": "serre_02",
                "sensor_id": "s2",
                "sensor_type": "soil_moisture",
                "value": 45.0,
                "unit": "percent",
                "timestamp": "2026-12-15T10:05:00Z",
            }
        ),
        "mesures_serre",
        1,
        11,
        None,
    )

    keys = flush_micro_batch(s3, "smart-greenhouse", [r1, r2])
    assert len(keys) == 1
    assert keys[0].startswith("bronze/sensor_measurements/event_date=2026-12-15/part-")
    assert len(s3.objects) == 1
    lines = s3.objects[0][2].decode().strip().splitlines()
    assert len(lines) == 2
