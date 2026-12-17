"""Create the MinIO bucket and the folders (prefixes) of the data lake.

It waits for MinIO to be ready, and it stops with a clear message
if the user name or password is wrong.

Run:  docker compose exec pipeline-api python -m lakehouse.bronze.init_bucket
"""
import os
import sys
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError

ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
BUCKET = os.getenv("MINIO_BUCKET", "smart-greenhouse")

PREFIXES = [
    "bronze/sensor_measurements/",
    "silver/sensor_measurements/",
    "gold/gold_greenhouse_hourly/",
    "gold/gold_alerts/",
    "gold/gold_soil_moisture_predictions/",
    "gold/greenhouse_hourly/",   # JSON export: data.json
    "gold/alerts/",              # JSON export: data.json
    "gold/predictions/",         # JSON export: data.json
    "gold/soil_moisture_predictions/",
    "quarantine/bronze_rejected/",
    "quarantine/silver_rejected/",
]


def make_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "greenhouse"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "greenhouse-secret-change-me"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def bucket_exists(s3):
    """True if the bucket exists. Stops on wrong credentials."""
    try:
        s3.head_bucket(Bucket=BUCKET)
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchBucket"):
            return False
        if code in ("403", "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"):
            sys.exit("MinIO refused access: check MINIO_ROOT_USER / MINIO_ROOT_PASSWORD in .env")
        raise


def main(retries=20, wait_seconds=3):
    s3 = make_client()
    for attempt in range(1, retries + 1):
        try:
            exists = bucket_exists(s3)
            break
        except EndpointConnectionError:
            print(f"MinIO not ready ({attempt}/{retries}), waiting {wait_seconds}s ...")
            time.sleep(wait_seconds)
    else:
        sys.exit(f"MinIO is not reachable at {ENDPOINT}")

    if not exists:
        s3.create_bucket(Bucket=BUCKET)
        print(f"Bucket created: {BUCKET}")
    for prefix in PREFIXES:
        s3.put_object(Bucket=BUCKET, Key=prefix)
    print(f"Bucket ready: {BUCKET} ({len(PREFIXES)} folders)")


if __name__ == "__main__":
    main()
