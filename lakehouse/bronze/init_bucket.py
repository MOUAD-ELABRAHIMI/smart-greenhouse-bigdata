"""Create the MinIO bucket and marker prefixes used by the pipeline."""
import os, boto3
from botocore.client import Config
s3=boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT","http://localhost:9000"), aws_access_key_id=os.getenv("MINIO_ROOT_USER","greenhouse"), aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD","greenhouse-secret-change-me"), config=Config(signature_version="s3v4"), region_name="us-east-1")
bucket=os.getenv("MINIO_BUCKET","smart-greenhouse")
try: s3.head_bucket(Bucket=bucket)
except Exception: s3.create_bucket(Bucket=bucket)
for prefix in ["bronze/sensor_measurements/", "silver/sensor_measurements/", "gold/greenhouse_hourly/", "gold/alerts/", "gold/soil_moisture_predictions/"]:
    s3.put_object(Bucket=bucket, Key=prefix)
print(f"Bucket ready: {bucket}")
