"""Unit tests for the validated Kafka producer with retry handling."""

from __future__ import annotations

from typing import Any

import pytest

from ingestion.producers import kafka_producer


class _FakeFuture:
    def __init__(self, fail_times: int = 0) -> None:
        self._fail_times = fail_times
        self.calls = 0

    def get(self, timeout: float = 10) -> None:
        self.calls += 1
        if self.calls <= self._fail_times:
            raise RuntimeError("transient broker error")


class _FakeKafkaProducer:
    def __init__(self, fail_times: int = 0) -> None:
        self.sent: list[tuple[str, str, dict[str, Any]]] = []
        self._fail_times = fail_times
        self._attempts = 0
        self.flushed = False
        self.closed = False

    def send(self, topic: str, key: str, value: dict[str, Any]) -> _FakeFuture:
        self._attempts += 1
        self.sent.append((topic, key, value))
        fail = 1 if self._attempts <= self._fail_times else 0
        return _FakeFuture(fail_times=fail)

    def flush(self, timeout: float = 10) -> None:
        self.flushed = True

    def close(self) -> None:
        self.closed = True


def _valid_event() -> dict[str, Any]:
    return {
        "event_id": "evt-100",
        "greenhouse_id": "serre_01",
        "sensor_id": "serre_01_temperature",
        "sensor_type": "temperature",
        "value": 24.0,
        "unit": "C",
        "timestamp": "2026-12-16T10:00:00Z",
    }


def test_publish_retries_transient_errors_and_flushes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Kafka producer retries transient failures and closes cleanly."""
    fake = _FakeKafkaProducer(fail_times=2)
    monkeypatch.setattr(kafka_producer, "KafkaProducer", lambda **_kwargs: fake)
    monkeypatch.setattr(kafka_producer.time, "sleep", lambda _secs: None)

    kafka_producer.publish([_valid_event()], bootstrap_servers="kafka:9092", topic="mesures_serre")

    assert len(fake.sent) == 3
    assert fake.sent[0][0] == "mesures_serre"
    assert fake.sent[0][1] == "serre_01"
    assert fake.flushed is True
    assert fake.closed is True


def test_publish_raises_after_exhausting_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Kafka producer propagates error once max retries are exhausted."""
    fake = _FakeKafkaProducer(fail_times=5)
    monkeypatch.setattr(kafka_producer, "KafkaProducer", lambda **_kwargs: fake)
    monkeypatch.setattr(kafka_producer.time, "sleep", lambda _secs: None)

    with pytest.raises(RuntimeError, match="transient broker error"):
        kafka_producer.publish(
            [_valid_event()],
            bootstrap_servers="kafka:9092",
            topic="mesures_serre",
            retries=3,
        )
    assert fake.flushed is True
    assert fake.closed is True
