"""Bounded Kafka consumer that persists original events as Bronze JSONL objects."""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timezone

import boto3
from botocore.client import Config
from kafka import KafkaConsumer

from config.settings import configure_logging, get_settings
from ingestion.schemas.event import validate_event

logger = logging.getLogger(__name__)


def main() -> None:
    """Consume validated Kafka messages and write raw JSONL objects to MinIO."""
    configure_logging()
    parser = argparse.ArgumentParser(description="Consume Kafka events into Bronze MinIO storage.")
    parser.add_argument("--max-messages", type=int, default=100)
    args = parser.parse_args()

    settings = get_settings()
    consumer = KafkaConsumer(
        settings.kafka_topic_sensor_measurements,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_bronze_group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    s3_client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    count = 0
    try:
        for message in consumer:
            event = validate_event(message.value)
            day = event["timestamp"][:10]
            key = (
                f"bronze/sensor_measurements/event_date={day}/"
                f"batch-{int(time.time())}-{message.offset}.jsonl"
            )
            event["ingested_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            s3_client.put_object(
                Bucket=settings.minio_bucket,
                Key=key,
                Body=f"{json.dumps(event)}\n".encode("utf-8"),
            )
            count += 1
            if count >= args.max_messages:
                break
    finally:
        consumer.close()

    logger.info("Bronze persisted %d events", count)


if __name__ == "__main__":
    main()
