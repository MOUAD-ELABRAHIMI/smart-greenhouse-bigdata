"""Inspect Hudi tables with Spark; run inside spark-runner or spark-submit."""
import argparse
from pyspark.sql import SparkSession

def main():
    p=argparse.ArgumentParser(); p.add_argument("--base-path", default="/opt/smart-greenhouse/data/hudi"); args=p.parse_args()
    spark=SparkSession.builder.appName("hudi-inspect").getOrCreate()
    for name in ["silver_sensor_measurements","gold_greenhouse_hourly","gold_alerts","gold_soil_moisture_predictions"]:
        path=f"{args.base_path}/{name}"
        try: print(f"\n{name}"); spark.read.format("hudi").load(path).printSchema(); print("rows=", spark.read.format("hudi").load(path).count())
        except Exception as exc: print(f"{name}: unavailable ({exc})")
    spark.stop()
if __name__ == "__main__": main()
