"""Structured Streaming Kafka -> Bronze JSONL micro-batch job."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from config.settings import configure_logging, get_settings

SCHEMA_FIELDS: tuple[str, ...] = (
    "event_id",
    "greenhouse_id",
    "sensor_id",
    "sensor_type",
    "unit",
    "timestamp",
    "simulation_scenario",
)


def main() -> None:
    """Stream Kafka sensor events into Bronze JSON files."""
    configure_logging()
    settings = get_settings()
    spark = SparkSession.builder.appName("smart-greenhouse-stream").getOrCreate()
    schema = T.StructType(
        [T.StructField(name, T.StringType()) for name in SCHEMA_FIELDS]
        + [T.StructField("value", T.DoubleType())]
    )
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic_sensor_measurements)
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), schema).alias("event"))
        .select("event.*")
    )
    query = (
        events.writeStream.format("json")
        .option("path", settings.bronze_stream_path)
        .option("checkpointLocation", settings.bronze_stream_checkpoint)
        .outputMode("append")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
