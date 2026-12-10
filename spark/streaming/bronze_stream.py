"""Structured Streaming Kafka -> Bronze JSONL micro-batch job."""
import os
from pyspark.sql import SparkSession, functions as F, types as T

def main():
    spark=(SparkSession.builder.appName("smart-greenhouse-stream").getOrCreate())
    schema=T.StructType([T.StructField(x,T.StringType()) for x in ["event_id","greenhouse_id","sensor_id","sensor_type","unit","timestamp","simulation_scenario"]]+[T.StructField("value",T.DoubleType())])
    events=(spark.readStream.format("kafka").option("kafka.bootstrap.servers",os.getenv("KAFKA_BOOTSTRAP_SERVERS","kafka:9092")).option("subscribe",os.getenv("KAFKA_TOPIC_SENSOR_MEASUREMENTS","sensor.measurements.v1")).option("startingOffsets","earliest").load().select(F.from_json(F.col("value").cast("string"),schema).alias("event")).select("event.*"))
    query=events.writeStream.format("json").option("path",os.getenv("BRONZE_STREAM_PATH","/opt/smart-greenhouse/data/bronze_stream")).option("checkpointLocation","/opt/smart-greenhouse/data/checkpoints/bronze_stream").outputMode("append").start(); query.awaitTermination()
if __name__ == "__main__": main()
