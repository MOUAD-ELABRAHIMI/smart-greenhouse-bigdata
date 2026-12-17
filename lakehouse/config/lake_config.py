"""Shared settings for the data lake (MinIO) and the lakehouse (Hudi).

All storage paths and the Spark session for the lake are built here,
so every job writes to the same places with the same settings.

Run jobs with `python -m ...` (not `spark-submit`), so that the
packages below are downloaded when Spark starts.
"""

import os

# ---------------------------------------------------------------------------
# Versions
# PySpark 3.5.x is built with Hadoop 3.3.4, so hadoop-aws must be 3.3.4 too.
# ---------------------------------------------------------------------------
HUDI_VERSION = "1.2.1"
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_VERSION = "1.12.262"  # the SDK version that hadoop-aws 3.3.4 needs

# ---------------------------------------------------------------------------
# MinIO / S3 settings (read from .env through docker compose)
# ---------------------------------------------------------------------------
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "greenhouse")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "greenhouse-secret-change-me")
BUCKET = os.getenv("MINIO_BUCKET", "smart-greenhouse")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_SENSOR_MEASUREMENTS", "mesures_serre")

# Root of the lake. Default = the MinIO bucket.
# For a test without MinIO you can set LAKE_BASE_PATH=/tmp/lake
LAKE_BASE = os.getenv("LAKE_BASE_PATH", f"s3a://{BUCKET}").rstrip("/")


def lake_path(*parts):
    """Build a path inside the lake, for example lake_path("silver", "x")."""
    return "/".join([LAKE_BASE] + [p.strip("/") for p in parts])


# One place for every path of the Medallion layers
BRONZE_PATH = lake_path("bronze", "sensor_measurements")  # JSONL, from bronze_writer.py
BRONZE_QUARANTINE_PATH = lake_path("quarantine", "bronze_rejected")  # JSONL, bad Kafka messages
QUARANTINE_PATH = lake_path("quarantine", "silver_rejected")  # Parquet, rows refused by Silver
SILVER_PATH = lake_path("silver", "sensor_measurements")
GOLD_BASE = lake_path("gold")
DEMO_PATH = lake_path("demo", "mor_demo")


def s3_client():
    """boto3 client for MinIO (used to write single files like data.json)."""
    import boto3
    from botocore.client import Config

    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def spark_packages(with_kafka=False):
    """Maven packages that Spark downloads when it starts."""
    import pyspark

    packages = [
        f"org.apache.hudi:hudi-spark3.5-bundle_2.12:{HUDI_VERSION}",
        f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
        f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_VERSION}",
    ]
    if with_kafka:
        packages.append(f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}")
    return ",".join(packages)


def build_spark(app_name, with_kafka=False):
    """Create a small Spark session that can read/write Hudi on MinIO.

    Memory is kept small (1 GB driver) because the Docker machine has
    only 6 GB of RAM for all containers.
    """
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.jars.packages", spark_packages(with_kafka))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        # Hudi settings
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
        )
        # S3A settings for MinIO
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(MINIO_ENDPOINT.startswith("https")).lower(),
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
