"""Bronze layer: copy the raw Kafka messages to MinIO as Parquet.

Rules of Bronze:
- The message is NOT changed: the JSON text is saved as it is (raw_value).
- Append only: files are never updated or deleted by the pipeline.
- Kafka information is kept (topic, partition, offset, Kafka time),
  so every row can be traced back to its Kafka message.

A checkpoint remembers the last Kafka offset, so each run only reads
new messages and no message is written twice.

Run once (reads all new messages, then stops):
    docker compose exec pipeline-api python -m lakehouse.bronze.bronze_writer
Run all the time (new files every 30 seconds):
    docker compose exec pipeline-api python -m lakehouse.bronze.bronze_writer --continuous
"""
import argparse

from pyspark.sql import functions as F

from lakehouse.config.lake_config import (
    BRONZE_CHECKPOINT, BRONZE_PATH, KAFKA_BOOTSTRAP, KAFKA_TOPIC, build_spark,
)


def to_bronze(kafka_df):
    """Turn Kafka rows into Bronze rows. The message text is not changed."""
    return (
        kafka_df.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("ingest_date", F.to_date("kafka_timestamp"))
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--continuous", action="store_true",
                        help="keep running and write every 30 seconds")
    args = parser.parse_args()

    spark = build_spark("bronze-writer", with_kafka=True)

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "5000")  # small batches = low memory
        .load()
    )

    writer = (
        to_bronze(kafka_df).writeStream.format("parquet")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .partitionBy("ingest_date")
        .outputMode("append")
    )
    if args.continuous:
        writer = writer.trigger(processingTime="30 seconds")
    else:
        writer = writer.trigger(availableNow=True)

    query = writer.start()
    print(f"Bronze: reading topic '{KAFKA_TOPIC}' -> {BRONZE_PATH}")
    query.awaitTermination()
    print("Bronze: done")
    spark.stop()


if __name__ == "__main__":
    main()
