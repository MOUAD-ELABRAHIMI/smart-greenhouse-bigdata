"""Batch Bronze -> Silver/Gold Hudi processing and MLlib training."""
import argparse
import os
from pathlib import Path

import boto3
from botocore.client import Config
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from lakehouse.hudi.table_config import *

DEFAULT_INPUT = "/opt/smart-greenhouse/data/bronze/*.jsonl"


def sync_bronze_from_minio(target_dir="/opt/smart-greenhouse/data/bronze"):
    """Download Bronze JSONL objects from MinIO into local disk if configured."""
    endpoint = os.getenv("MINIO_ENDPOINT")
    if not endpoint:
        return
    bronze_path = Path(target_dir)
    bronze_path.mkdir(parents=True, exist_ok=True)
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "greenhouse"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "greenhouse-secret-change-me"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    bucket = os.getenv("MINIO_BUCKET", "smart-greenhouse")
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix="bronze/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/") or not key.endswith(".jsonl"):
                continue
            dest = bronze_path / key.replace("/", "_")
            if not dest.exists():
                s3.download_file(bucket, key, str(dest))


def build_spark():
    return (SparkSession.builder.appName("smart-greenhouse-batch").config("spark.serializer","org.apache.spark.serializer.KryoSerializer").config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())

def process(spark, input_path, output_base, export_dir):
    raw=spark.read.json(input_path)
    typed=(raw.withColumn("event_ts", F.to_timestamp("timestamp")).withColumn("value",F.col("value").cast("double")).withColumn("event_date",F.to_date("event_ts")).withColumn("hour",F.date_trunc("hour","event_ts")).withColumn("precombine_ts",F.col("event_ts").cast("long")))
    valid=typed.filter(F.col("event_id").isNotNull() & F.col("greenhouse_id").isNotNull() & F.col("value").isNotNull()).dropDuplicates(["event_id"])
    silver_path=f"{output_base}/silver_sensor_measurements"
    valid.write.format("hudi").options(**hudi_options(SILVER_TABLE,"event_id")).mode("append").save(silver_path)
    pivot=(valid.groupBy("greenhouse_id","hour").pivot("sensor_type",["temperature","air_humidity","soil_moisture","light_intensity"]).agg(F.avg("value")))
    hourly=(pivot.withColumn("soil_moisture",F.round("soil_moisture",2)).withColumn("temperature",F.round("temperature",2)).withColumn("air_humidity",F.round("air_humidity",2)).withColumn("light_intensity",F.round("light_intensity",2)).withColumn("event_date",F.to_date("hour")).withColumn("precombine_ts",F.col("hour").cast("long")).withColumn("aggregate_id",F.concat_ws("_",F.col("greenhouse_id"),F.date_format("hour","yyyyMMddHH"))))
    alerts=(hourly.withColumn("alert_type",F.when(F.col("soil_moisture") < 20,"LOW_SOIL_MOISTURE").when(F.col("temperature") > 35,"HIGH_TEMPERATURE").when(F.col("air_humidity") > 90,"HIGH_HUMIDITY")).filter(F.col("alert_type").isNotNull()).withColumn("alert_id",F.concat_ws("_",F.col("aggregate_id"),F.col("alert_type"))))
    hourly.write.format("hudi").options(**hudi_options(GOLD_HOURLY_TABLE,"aggregate_id", "event_date")).mode("append").save(f"{output_base}/gold_greenhouse_hourly")
    alerts.write.format("hudi").options(**hudi_options(GOLD_ALERTS_TABLE,"alert_id", "event_date")).mode("append").save(f"{output_base}/gold_alerts")
    hourly.coalesce(1).write.mode("overwrite").json(f"{export_dir}/greenhouse_hourly")
    alerts.coalesce(1).write.mode("overwrite").json(f"{export_dir}/alerts")
    train=silver_with_features(valid)
    if train.count() >= 8:
        features=["soil_moisture","temperature","air_humidity","light_intensity","hour_num"]
        assembler=VectorAssembler(inputCols=features,outputCol="features",handleInvalid="skip")
        model=RandomForestRegressor(featuresCol="features",labelCol="label",predictionCol="prediction",numTrees=30,maxDepth=5,seed=42)
        pipeline=Pipeline(stages=[assembler,model]); train_data,test_data=train.randomSplit([0.8,0.2],seed=42)
        fitted=pipeline.fit(train_data); pred=fitted.transform(test_data)
        if pred.count() > 0:
            metrics=pred.select(F.sqrt(F.avg(F.pow(F.col("label")-F.col("prediction"),2))).alias("rmse"),F.avg(F.abs(F.col("label")-F.col("prediction"))).alias("mae")).first()
            mean_label=train_data.agg(F.avg("label").alias("m")).first()["m"]
            ss_tot=train_data.select(F.sum(F.pow(F.col("label")-F.lit(mean_label),2)).alias("x")).first()["x"] or 1.0
            ss_res=pred.select(F.sum(F.pow(F.col("label")-F.col("prediction"),2)).alias("x")).first()["x"] or 0.0
            r2=float(1-(ss_res/ss_tot))
            pred_out=pred.select("greenhouse_id","event_ts","prediction").withColumn("prediction_horizon_minutes",F.lit(60)).withColumn("event_date",F.to_date("event_ts")).withColumn("precombine_ts",F.col("event_ts").cast("long")).withColumn("prediction_id",F.concat_ws("_",F.col("greenhouse_id"),F.date_format("event_ts","yyyyMMddHHmm")))
            pred_out.write.format("hudi").options(**hudi_options(GOLD_PREDICTIONS_TABLE,"prediction_id","event_date")).mode("append").save(f"{output_base}/gold_soil_moisture_predictions")
            pred_out.coalesce(1).write.mode("overwrite").json(f"{export_dir}/predictions")
            spark.createDataFrame([(float(metrics[0]),float(metrics[1]),r2)],"rmse double, mae double, r2 double").coalesce(1).write.mode("overwrite").json(f"{export_dir}/model_metrics")

def silver_with_features(df):
    p=df.groupBy("greenhouse_id","event_ts").pivot("sensor_type").agg(F.first("value"))
    w=Window.partitionBy("greenhouse_id").orderBy("event_ts")
    return p.withColumn("label",F.lead("soil_moisture").over(w)).withColumn("hour_num",F.hour("event_ts")).filter(F.col("label").isNotNull()).select("greenhouse_id","event_ts","soil_moisture","temperature","air_humidity","light_intensity","hour_num","label")

def main():
    p=argparse.ArgumentParser(); p.add_argument("--input",default=DEFAULT_INPUT); p.add_argument("--output-base",default="/opt/smart-greenhouse/data/hudi"); p.add_argument("--export-dir",default="/opt/smart-greenhouse/data/gold"); a=p.parse_args()
    if a.input == DEFAULT_INPUT:
        sync_bronze_from_minio()
    spark=build_spark(); process(spark,a.input,a.output_base,a.export_dir); spark.stop()
if __name__ == "__main__": main()
