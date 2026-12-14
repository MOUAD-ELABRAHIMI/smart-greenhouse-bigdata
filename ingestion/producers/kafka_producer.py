"""Kafka producer with validation, bounded retries, and local file demo mode."""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from config.settings import configure_logging, get_settings
from ingestion.schemas.event import validate_event
from ingestion.simulator.simulator import generate_events

try:
    from kafka import KafkaProducer
except ImportError:  # Allows running simulator tests without Kafka dependencies installed.
    KafkaProducer = None

logger = logging.getLogger(__name__)


def publish(
    events: Iterable[dict[str, Any]],
    bootstrap_servers: str | None = None,
    topic: str | None = None,
    retries: int = 5,
) -> None:
    """Validate and publish events to Kafka with exponential-backoff retries."""
    if KafkaProducer is None:
        raise RuntimeError("kafka-python is required to publish to Kafka")

    settings = get_settings()
    resolved_servers = bootstrap_servers or settings.kafka_bootstrap_servers
    resolved_topic = topic or settings.kafka_topic_sensor_measurements

    producer = KafkaProducer(
        bootstrap_servers=resolved_servers.split(","),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
    )
    published = 0
    try:
        for event in events:
            validate_event(event)
            for attempt in range(retries):
                try:
                    producer.send(
                        resolved_topic,
                        key=event["greenhouse_id"],
                        value=event,
                    ).get(timeout=10)
                    published += 1
                    break
                except Exception:
                    if attempt == retries - 1:
                        raise
                    time.sleep(2**attempt)
    finally:
        producer.flush(timeout=10)
        producer.close()
    logger.info("Published %d events to topic %s", published, resolved_topic)


def main() -> None:
    """CLI entry point for publishing or exporting validated simulated events."""
    configure_logging()
    parser = argparse.ArgumentParser(description="Publish greenhouse events to Kafka.")
    parser.add_argument("--events", type=int, default=60)
    parser.add_argument("--greenhouses", type=int, default=3)
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--topic", default=None)
    parser.add_argument(
        "--output",
        type=Path,
        help="Write validated JSONL instead of publishing to Kafka",
    )
    args = parser.parse_args()

    events = list(generate_events(args.greenhouses, args.events))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        lines = "\n".join(json.dumps(validate_event(event)) for event in events)
        args.output.write_text(f"{lines}\n", encoding="utf-8")
        logger.info("Wrote %d validated events to %s", len(events), args.output)
    else:
        publish(events, args.bootstrap_servers, args.topic)


if __name__ == "__main__":
    main()
