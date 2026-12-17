"""Bronze layer: continuous Kafka -> MinIO writer (JSONL micro-batches).

Rules of Bronze:
- The original message is kept as it is (raw_payload).
- Kafka information is kept (topic, partition, offset, key, Kafka time).
- Append only: one new file per micro-batch, files are never changed.
- Bad messages are NOT lost: they go to the quarantine folder with the reason
  (quarantine/bronze_rejected/ingest_date=.../part-....jsonl).

Files:
    bronze/sensor_measurements/event_date=YYYY-MM-DD/part-<time>-<first offset>-<last offset>.jsonl

The Spark job of Student 3 (spark/transformations/process_batch.py) reads these
.jsonl files, so the format must stay JSONL.

Run (it runs all the time, as the "bronze-writer" service):
    docker compose up -d bronze-writer
Test run (stop after 3 micro-batches):
    docker compose exec pipeline-api python -m lakehouse.bronze.bronze_writer --max-batches 3
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from config.settings import configure_logging, get_settings
from ingestion.schemas.event import validate_event

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BronzeRecord:
    """Envelope combining validated measurement fields, raw payload, and Kafka metadata."""

    event_date: str
    payload: dict[str, Any]


def build_bronze_record(
    raw_value: bytes | str,
    topic: str,
    partition: int,
    offset: int,
    kafka_timestamp_ms: int | None,
    key: bytes | str | None = None,
) -> BronzeRecord:
    """Parse, validate, and wrap a Kafka message with its provenance metadata."""
    raw_text = (
        raw_value.decode("utf-8", errors="replace")
        if isinstance(raw_value, (bytes, bytearray))
        else raw_value
    )
    parsed = json.loads(raw_text)
    if not isinstance(parsed, dict):
        raise ValueError("Bronze message payload must be a JSON object")

    validated = validate_event(parsed)
    event_date = validated["timestamp"][:10]
    decoded_key = (
        key.decode("utf-8", errors="replace") if isinstance(key, (bytes, bytearray)) else key
    )
    ingested_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    envelope: dict[str, Any] = {
        **validated,
        "raw_payload": raw_text,
        "kafka_metadata": {
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "key": decoded_key,
            "kafka_timestamp_ms": kafka_timestamp_ms,
            "ingested_at": ingested_at,
        },
        "ingested_at": ingested_at,
    }
    return BronzeRecord(event_date=event_date, payload=envelope)


def flush_micro_batch(
    s3_client: Any,
    bucket: str,
    records: list[BronzeRecord],
    prefix: str = "bronze/sensor_measurements",
) -> list[str]:
    """Write buffered records grouped by event_date as consolidated JSONL objects in MinIO."""
    if not records:
        return []

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        grouped[rec.event_date].append(rec.payload)

    written_keys: list[str] = []
    batch_ts = int(time.time() * 1000)
    for event_date, items in grouped.items():
        offsets = [item["kafka_metadata"]["offset"] for item in items]
        key = (
            f"{prefix}/event_date={event_date}/part-{batch_ts}-{min(offsets)}-{max(offsets)}.jsonl"
        )
        body = "\n".join(json.dumps(item) for item in items) + "\n"
        s3_client.put_object(Bucket=bucket, Key=key, Body=body.encode())
        written_keys.append(key)
        logger.info("Flushed %d Bronze records to s3://%s/%s", len(items), bucket, key)
    return written_keys


QUARANTINE_PREFIX = "quarantine/bronze_rejected"


def build_quarantine_record(
    raw_value: bytes | str,
    reason: str,
    topic: str,
    partition: int,
    offset: int,
    kafka_timestamp_ms: int | None,
    key: bytes | str | None = None,
) -> dict[str, Any]:
    """Wrap a bad Kafka message with the reason, so it is not lost."""
    raw_text = (
        raw_value.decode("utf-8", errors="replace")
        if isinstance(raw_value, (bytes, bytearray))
        else str(raw_value)
    )
    decoded_key = (
        key.decode("utf-8", errors="replace") if isinstance(key, (bytes, bytearray)) else key
    )
    return {
        "raw_payload": raw_text,
        "reason": reason[:500],
        "kafka_metadata": {
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "key": decoded_key,
            "kafka_timestamp_ms": kafka_timestamp_ms,
        },
        "rejected_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }


def flush_quarantine(
    s3_client: Any,
    bucket: str,
    items: list[dict[str, Any]],
    prefix: str = QUARANTINE_PREFIX,
) -> str | None:
    """Write bad messages as one JSONL file in the quarantine folder."""
    if not items:
        return None
    ingest_date = items[0]["rejected_at"][:10]
    offsets = [item["kafka_metadata"]["offset"] for item in items]
    key = (
        f"{prefix}/ingest_date={ingest_date}/"
        f"part-{int(time.time() * 1000)}-{min(offsets)}-{max(offsets)}.jsonl"
    )
    body = "\n".join(json.dumps(item) for item in items) + "\n"
    s3_client.put_object(Bucket=bucket, Key=key, Body=body.encode())
    logger.warning("Sent %d bad messages to quarantine s3://%s/%s", len(items), bucket, key)
    return key


def ensure_bucket(s3_client: Any, bucket: str) -> None:
    """Create the target MinIO bucket if it does not already exist."""
    try:
        s3_client.head_bucket(Bucket=bucket)
    except Exception:
        s3_client.create_bucket(Bucket=bucket)


def run_bronze_writer(
    batch_size: int,
    flush_interval_seconds: float,
    max_batches: int = 0,
) -> int:
    """Continuously consume Kafka messages and flush micro-batches to MinIO."""
    import boto3
    from botocore.client import Config
    from kafka import KafkaConsumer

    settings = get_settings()
    consumer = KafkaConsumer(
        settings.kafka_topic_sensor_measurements,
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        group_id=settings.kafka_bronze_group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    s3_client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    ensure_bucket(s3_client, settings.minio_bucket)

    running = True

    def _stop(_signum: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    buffer: list[BronzeRecord] = []
    rejected: list[dict[str, Any]] = []
    last_flush = time.monotonic()
    batches_written = 0

    try:
        while running and (max_batches == 0 or batches_written < max_batches):
            polled = consumer.poll(timeout_ms=1000, max_records=batch_size)
            for _tp, messages in polled.items():
                for msg in messages:
                    try:
                        record = build_bronze_record(
                            raw_value=msg.value,
                            topic=msg.topic,
                            partition=msg.partition,
                            offset=msg.offset,
                            kafka_timestamp_ms=msg.timestamp,
                            key=msg.key,
                        )
                        buffer.append(record)
                    except Exception as exc:
                        logger.warning(
                            "Invalid record at %s[%d]@%d -> quarantine: %s",
                            msg.topic,
                            msg.partition,
                            msg.offset,
                            exc,
                        )
                        rejected.append(
                            build_quarantine_record(
                                raw_value=msg.value,
                                reason=f"{type(exc).__name__}: {exc}",
                                topic=msg.topic,
                                partition=msg.partition,
                                offset=msg.offset,
                                kafka_timestamp_ms=msg.timestamp,
                                key=msg.key,
                            )
                        )

            elapsed = time.monotonic() - last_flush
            pending = len(buffer) + len(rejected)
            if pending and (pending >= batch_size or elapsed >= flush_interval_seconds):
                # Write good and bad messages first, then commit the Kafka offsets
                flush_micro_batch(s3_client, settings.minio_bucket, buffer)
                flush_quarantine(s3_client, settings.minio_bucket, rejected)
                consumer.commit()
                buffer.clear()
                rejected.clear()
                last_flush = time.monotonic()
                batches_written += 1

        if buffer or rejected:
            flush_micro_batch(s3_client, settings.minio_bucket, buffer)
            flush_quarantine(s3_client, settings.minio_bucket, rejected)
            consumer.commit()
            batches_written += 1
    finally:
        consumer.close()
        logger.info("Bronze writer stopped after %d micro-batches", batches_written)

    return batches_written


def main() -> None:
    """CLI entry point for the continuous Bronze micro-batch writer."""
    configure_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Continuous Kafka -> MinIO Bronze writer.")
    parser.add_argument("--batch-size", type=int, default=settings.bronze_batch_size)
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=settings.bronze_flush_interval_seconds,
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=0,
        help="Stop after N micro-batches (0 = run continuously)",
    )
    args = parser.parse_args()
    run_bronze_writer(
        batch_size=args.batch_size,
        flush_interval_seconds=args.flush_interval,
        max_batches=args.max_batches,
    )


if __name__ == "__main__":
    main()
