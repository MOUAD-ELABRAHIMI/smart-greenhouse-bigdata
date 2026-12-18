"""Batch Bronze -> Silver/Gold Hudi processing and MLlib training."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import boto3
from botocore.client import Config
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from config.settings import configure_logging, get_settings
from lakehouse.hudi.table_config import (
    GOLD_ALERTS_TABLE,
    GOLD_HOURLY_TABLE,
    GOLD_PREDICTIONS_TABLE,
    SILVER_TABLE,
    hudi_options,
    silver_hudi_options,
)

logger = logging.getLogger(__name__)

SENSOR_TYPES: list[str] = ["temperature", "air_humidity", "soil_moisture", "light_intensity"]
IRRIGATION_THRESHOLD = 20.0
FEATURE_COLUMNS: list[str] = [
    "soil_moisture",
    "temperature",
    "air_humidity",
    "light_intensity",
    "hour_num",
]

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), False),
        T.StructField("greenhouse_id", T.StringType(), False),
        T.StructField("sensor_id", T.StringType(), False),
        T.StructField("sensor_type", T.StringType(), False),
        T.StructField("value", T.DoubleType(), False),
        T.StructField("unit", T.StringType(), False),
        T.StructField("timestamp", T.StringType(), False),
        T.StructField("simulation_scenario", T.StringType(), True),
        T.StructField("ingested_at", T.StringType(), True),
    ]
)


def sync_bronze_from_minio(target_dir: str | None = None) -> None:
    """Download Bronze JSONL objects from MinIO into local disk if configured."""
    settings = get_settings()
    if not settings.minio_endpoint:
        return

    bronze_path = Path(target_dir or settings.bronze_dir)
    bronze_path.mkdir(parents=True, exist_ok=True)
    s3_client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    paginator = s3_client.get_paginator("list_objects_v2")
    downloaded = 0
    for page in paginator.paginate(Bucket=settings.minio_bucket, Prefix="bronze/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/") or not key.endswith(".jsonl"):
                continue
            dest = bronze_path / key.replace("/", "_")
            if not dest.exists():
                s3_client.download_file(settings.minio_bucket, key, str(dest))
                downloaded += 1
    logger.info("Synced %d new Bronze files from MinIO into %s", downloaded, bronze_path)


def build_spark() -> SparkSession:
    """Create a SparkSession configured with Kryo and Apache Hudi extensions."""
    return (
        SparkSession.builder.appName("smart-greenhouse-batch")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .getOrCreate()
    )


def silver_with_features(df: DataFrame) -> DataFrame:
    """Pivot Silver measurements by timestamp and attach next-reading soil moisture label."""
    pivoted = df.groupBy("greenhouse_id", "event_ts").pivot("sensor_type").agg(F.first("value"))
    window = Window.partitionBy("greenhouse_id").orderBy("event_ts")
    return (
        pivoted.withColumn("label", F.lead("soil_moisture").over(window))
        .withColumn("hour_num", F.hour("event_ts"))
        .filter(F.col("label").isNotNull())
        .select(
            "greenhouse_id",
            "event_ts",
            "soil_moisture",
            "temperature",
            "air_humidity",
            "light_intensity",
            "hour_num",
            "label",
        )
    )


def process(spark: SparkSession, input_path: str, output_base: str, export_dir: str) -> None:
    """Run Bronze -> Silver (Hudi MoR) / Gold Hudi transformations, alerts, and MLlib training."""
    raw = spark.read.schema(BRONZE_SCHEMA).json(input_path)
    typed = (
        raw.withColumn("event_ts", F.to_timestamp("timestamp"))
        .withColumn("value", F.col("value").cast("double"))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("hour", F.date_trunc("hour", "event_ts"))
        .withColumn("precombine_ts", F.col("event_ts").cast("long"))
        .withColumn(
            "measurement_key",
            F.concat_ws("|", F.col("greenhouse_id"), F.col("sensor_id"), F.col("timestamp")),
        )
    )
    valid = typed.filter(
        F.col("event_id").isNotNull()
        & F.col("greenhouse_id").isNotNull()
        & F.col("sensor_id").isNotNull()
        & F.col("value").isNotNull()
        & F.col("event_ts").isNotNull()
    ).dropDuplicates(["measurement_key"])

    silver_path = f"{output_base}/{SILVER_TABLE}"
    (
        valid.write.format("hudi")
        .options(**silver_hudi_options(SILVER_TABLE))
        .mode("append")
        .save(silver_path)
    )

    pivoted = (
        valid.groupBy("greenhouse_id", "hour")
        .pivot("sensor_type", SENSOR_TYPES)
        .agg(F.avg("value"))
    )
    hourly = (
        pivoted.withColumn("soil_moisture", F.round("soil_moisture", 2))
        .withColumn("temperature", F.round("temperature", 2))
        .withColumn("air_humidity", F.round("air_humidity", 2))
        .withColumn("light_intensity", F.round("light_intensity", 2))
        .withColumn("event_date", F.to_date("hour"))
        .withColumn("precombine_ts", F.col("hour").cast("long"))
        .withColumn(
            "aggregate_id",
            F.concat_ws("_", F.col("greenhouse_id"), F.date_format("hour", "yyyyMMddHH")),
        )
    )
    alerts = (
        hourly.withColumn(
            "alert_type",
            F.when(F.col("soil_moisture") < 20, "LOW_SOIL_MOISTURE")
            .when(F.col("temperature") > 35, "HIGH_TEMPERATURE")
            .when(F.col("air_humidity") > 90, "HIGH_HUMIDITY"),
        )
        .filter(F.col("alert_type").isNotNull())
        .withColumn(
            "alert_id",
            F.concat_ws("_", F.col("aggregate_id"), F.col("alert_type")),
        )
    )

    (
        hourly.write.format("hudi")
        .options(**hudi_options(GOLD_HOURLY_TABLE, "aggregate_id", "event_date"))
        .mode("append")
        .save(f"{output_base}/{GOLD_HOURLY_TABLE}")
    )
    (
        alerts.write.format("hudi")
        .options(**hudi_options(GOLD_ALERTS_TABLE, "alert_id", "event_date"))
        .mode("append")
        .save(f"{output_base}/{GOLD_ALERTS_TABLE}")
    )
    hourly_export = hourly.select(
        "greenhouse_id",
        F.date_format(F.col("hour"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hour"),
        "temperature",
        "air_humidity",
        "soil_moisture",
        "light_intensity",
    )
    hourly_export.coalesce(1).write.mode("overwrite").json(f"{export_dir}/greenhouse_hourly")
    alerts.coalesce(1).write.mode("overwrite").json(f"{export_dir}/alerts_batch")

    train = silver_with_features(valid)
    if train.count() >= 8:
        assembler = VectorAssembler(
            inputCols=FEATURE_COLUMNS,
            outputCol="features",
            handleInvalid="skip",
        )
        model = RandomForestRegressor(
            featuresCol="features",
            labelCol="label",
            predictionCol="prediction",
            numTrees=30,
            maxDepth=5,
            seed=42,
        )
        pipeline = Pipeline(stages=[assembler, model])
        train_data, test_data = train.randomSplit([0.8, 0.2], seed=42)
        fitted = pipeline.fit(train_data)
        pred = fitted.transform(test_data)
        if pred.count() > 0:
            metrics = pred.select(
                F.sqrt(F.avg(F.pow(F.col("label") - F.col("prediction"), 2))).alias("rmse"),
                F.avg(F.abs(F.col("label") - F.col("prediction"))).alias("mae"),
            ).first()
            mean_label = train_data.agg(F.avg("label").alias("m")).first()["m"]
            ss_tot = (
                train_data.select(
                    F.sum(F.pow(F.col("label") - F.lit(mean_label), 2)).alias("x")
                ).first()["x"]
                or 1.0
            )
            ss_res = (
                pred.select(
                    F.sum(F.pow(F.col("label") - F.col("prediction"), 2)).alias("x")
                ).first()["x"]
                or 0.0
            )
            r2 = float(1 - (ss_res / ss_tot))
            pred_out = (
                pred.select("greenhouse_id", "event_ts", "prediction")
                .withColumn("prediction_horizon_minutes", F.lit(60))
                .withColumn("event_date", F.to_date("event_ts"))
                .withColumn("precombine_ts", F.col("event_ts").cast("long"))
                .withColumn(
                    "prediction_id",
                    F.concat_ws(
                        "_",
                        F.col("greenhouse_id"),
                        F.date_format("event_ts", "yyyyMMddHHmm"),
                    ),
                )
            )
            (
                pred_out.write.format("hudi")
                .options(**hudi_options(GOLD_PREDICTIONS_TABLE, "prediction_id", "event_date"))
                .mode("append")
                .save(f"{output_base}/{GOLD_PREDICTIONS_TABLE}")
            )
            latest_predictions = (
                pred_out.withColumn(
                    "_prediction_rank",
                    F.row_number().over(
                        Window.partitionBy("greenhouse_id").orderBy(F.col("event_ts").desc())
                    ),
                )
                .filter(F.col("_prediction_rank") == 1)
                .drop("_prediction_rank")
            )
            prediction_export = latest_predictions.select(
                "greenhouse_id",
                F.col("prediction").cast("double").alias("predicted_soil_moisture"),
                (F.col("prediction") < IRRIGATION_THRESHOLD).alias("irrigation_needed"),
            )
            prediction_export.coalesce(1).write.mode("overwrite").json(f"{export_dir}/predictions")
            spark.createDataFrame(
                [(float(metrics[0]), float(metrics[1]), r2)],
                "rmse double, mae double, r2 double",
            ).coalesce(1).write.mode("overwrite").json(f"{export_dir}/model_metrics")
            logger.info(
                "Model trained: rmse=%.4f mae=%.4f r2=%.4f",
                float(metrics[0]),
                float(metrics[1]),
                r2,
            )


def main() -> None:
    """CLI entry point for batch Spark processing and MLlib training."""
    configure_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Run Smart Greenhouse Spark batch job.")
    parser.add_argument("--input", default=settings.bronze_input_glob)
    parser.add_argument("--output-base", default=settings.hudi_base_path)
    parser.add_argument("--export-dir", default=settings.gold_export_dir)
    args = parser.parse_args()

    if args.input == settings.bronze_input_glob:
        sync_bronze_from_minio(settings.bronze_dir)

    spark = build_spark()
    try:
        process(spark, args.input, args.output_base, args.export_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
