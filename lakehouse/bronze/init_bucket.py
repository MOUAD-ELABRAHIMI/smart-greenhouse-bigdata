"""Create the MinIO bucket and Medallion prefixes used by the pipeline."""

from __future__ import annotations

import logging
import sys
import time
from typing import Any

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from config.settings import configure_logging, get_settings

logger = logging.getLogger(__name__)

MEDALLION_PREFIXES: tuple[str, ...] = (
    "bronze/sensor_measurements/",
    "silver/sensor_measurements/",
    "gold/gold_greenhouse_hourly/",
    "gold/gold_alerts/",
    "gold/gold_soil_moisture_predictions/",
    "gold/greenhouse_hourly/",
    "gold/alerts/",
    "gold/predictions/",
    "gold/soil_moisture_predictions/",
    "quarantine/bronze_rejected/",
    "quarantine/silver_rejected/",
)


def bucket_exists(s3_client: Any, bucket: str) -> bool:
    """Return True if the bucket exists, or exit clearly on invalid credentials."""
    try:
        s3_client.head_bucket(Bucket=bucket)
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchBucket"):
            return False
        if code in ("403", "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"):
            sys.exit("MinIO refused access: check MINIO_ROOT_USER / MINIO_ROOT_PASSWORD in .env")
        raise


def init_bucket(retries: int = 20, wait_seconds: int = 3) -> None:
    """Wait for MinIO, ensure the target bucket exists, and create Medallion prefixes."""
    settings = get_settings()
    s3_client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    bucket = settings.minio_bucket

    for attempt in range(1, retries + 1):
        try:
            exists = bucket_exists(s3_client, bucket)
            break
        except EndpointConnectionError:
            logger.info(
                "MinIO not ready (%d/%d), waiting %ds...",
                attempt,
                retries,
                wait_seconds,
            )
            time.sleep(wait_seconds)
    else:
        sys.exit(f"MinIO is not reachable at {settings.minio_endpoint}")

    if not exists:
        s3_client.create_bucket(Bucket=bucket)
        logger.info("Bucket created: %s", bucket)

    for prefix in MEDALLION_PREFIXES:
        s3_client.put_object(Bucket=bucket, Key=prefix)

    logger.info("Bucket ready: %s (%d prefixes)", bucket, len(MEDALLION_PREFIXES))


def main() -> None:
    """CLI entry point for initializing MinIO bucket prefixes."""
    configure_logging()
    init_bucket()


if __name__ == "__main__":
    main()
