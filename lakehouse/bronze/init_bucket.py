"""Create the MinIO bucket and marker prefixes used by the pipeline."""

from __future__ import annotations

import logging

import boto3
from botocore.client import Config

from config.settings import configure_logging, get_settings

logger = logging.getLogger(__name__)

MEDALLION_PREFIXES: tuple[str, ...] = (
    "bronze/sensor_measurements/",
    "silver/sensor_measurements/",
    "gold/greenhouse_hourly/",
    "gold/alerts/",
    "gold/soil_moisture_predictions/",
)


def init_bucket() -> None:
    """Ensure the target MinIO bucket and Medallion marker prefixes exist."""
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
    try:
        s3_client.head_bucket(Bucket=bucket)
    except Exception:
        s3_client.create_bucket(Bucket=bucket)

    for prefix in MEDALLION_PREFIXES:
        s3_client.put_object(Bucket=bucket, Key=prefix)

    logger.info("Bucket ready: %s", bucket)


def main() -> None:
    """CLI entry point for initializing MinIO bucket prefixes."""
    configure_logging()
    init_bucket()


if __name__ == "__main__":
    main()
