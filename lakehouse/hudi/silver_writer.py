"""Silver layer: clean the Bronze messages and upsert them into a Hudi MoR table.

Steps:
1. Read Bronze JSONL files from MinIO (written by bronze/bronze_writer.py).
   Each line = the original message (raw_payload) + Kafka information.
2. Parse raw_payload with the shared schema.
3. Check each row (required fields, known sensor type, value in range).
   Bad rows go to quarantine/silver_rejected/ with the reason.
4. Upsert good rows into Silver (key = sensor_id + event_ts).
   A message sent twice is stored only once; the newest Kafka message wins.

Note: the Spark job of Student 3 (process_batch.py) also writes Silver with
silver_hudi_options(). This script is the lakehouse version on MinIO.

Run:
    docker compose exec pipeline-api python -m lakehouse.hudi.silver_writer
    docker compose exec pipeline-api python -m lakehouse.hudi.silver_writer --from-date 2026-12-16
"""

import argparse

from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse.config.lake_config import (
    BRONZE_PATH,
    QUARANTINE_PATH,
    SILVER_PATH,
    build_spark,
)
from lakehouse.hudi.table_config import silver_options
from lakehouse.schemas.sensor_event import SENSOR_EVENT_SCHEMA, VALUE_RANGES

REQUIRED = ["event_id", "greenhouse_id", "sensor_id", "sensor_type", "value", "timestamp"]

SILVER_COLUMNS = [
    "event_id",
    "greenhouse_id",
    "sensor_id",
    "sensor_type",
    "value",
    "unit",
    "event_ts",
    "event_date",
    "kafka_ts",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "ingested_at",
    "validation_status",
]

# Only the fields we need from one Bronze JSONL line
BRONZE_ENVELOPE_SCHEMA = T.StructType(
    [
        T.StructField("raw_payload", T.StringType()),
        T.StructField("ingested_at", T.StringType()),
        T.StructField(
            "kafka_metadata",
            T.StructType(
                [
                    T.StructField("topic", T.StringType()),
                    T.StructField("partition", T.IntegerType()),
                    T.StructField("offset", T.LongType()),
                    T.StructField("key", T.StringType()),
                    T.StructField("kafka_timestamp_ms", T.LongType()),
                ]
            ),
        ),
    ]
)


def read_bronze(spark, from_date=None):
    """Read all Bronze JSONL files (optionally only from one ingest date)."""
    df = (
        spark.read.schema(BRONZE_ENVELOPE_SCHEMA)
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.jsonl")
        .json(BRONZE_PATH)
    )
    if from_date:
        df = df.filter(F.to_date(F.to_timestamp("ingested_at")) >= F.lit(from_date))
    return df


def envelope_to_rows(envelope_df):
    """Bronze JSONL lines -> flat columns (raw message + Kafka information)."""
    ingested = F.to_timestamp("ingested_at")
    kafka_ms = F.col("kafka_metadata.kafka_timestamp_ms")
    return envelope_df.select(
        F.col("raw_payload").alias("raw_value"),
        F.col("kafka_metadata.topic").alias("kafka_topic"),
        F.col("kafka_metadata.partition").alias("kafka_partition"),
        F.col("kafka_metadata.offset").alias("kafka_offset"),
        # Kafka time in ms; if missing, use the Bronze ingest time
        F.coalesce(kafka_ms, F.unix_millis(ingested)).alias("kafka_ts"),
        ingested.alias("ingested_at"),
    )


def _reason_column():
    """Return the first problem of a row, or 'valid'."""
    reason = F.lit("valid")
    # Range checks (checked last, so they are written first here)
    for sensor_type, (low, high) in VALUE_RANGES.items():
        reason = F.when(
            (F.col("sensor_type") == sensor_type)
            & ((F.col("value") < low) | (F.col("value") > high)),
            F.lit(f"value_out_of_range:{sensor_type}"),
        ).otherwise(reason)
    reason = F.when(
        ~F.col("sensor_type").isin(list(VALUE_RANGES)), F.lit("unknown_sensor_type")
    ).otherwise(reason)
    reason = F.when(F.col("event_ts").isNull(), F.lit("bad_timestamp")).otherwise(reason)
    for field in reversed(REQUIRED):
        reason = F.when(F.col(field).isNull(), F.lit(f"missing:{field}")).otherwise(reason)
    # Broken JSON gives a row where every field is null (not a null row).
    all_fields_null = F.lit(True)
    for field in SENSOR_EVENT_SCHEMA.fieldNames():
        all_fields_null = all_fields_null & F.col(f"parsed.{field}").isNull()
    reason = F.when(F.col("parsed").isNull() | all_fields_null, F.lit("bad_json")).otherwise(reason)
    return reason


def prepare_silver(rows_df):
    """Flat Bronze rows -> one DataFrame with a validation_status column."""
    parsed = rows_df.withColumn("parsed", F.from_json("raw_value", SENSOR_EVENT_SCHEMA))
    rows = parsed.select(
        "parsed",
        "raw_value",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        "ingested_at",
        "parsed.*",
    )
    rows = (
        # Same id values as the Spark jobs (for example "serre_01"): only trim spaces
        rows.withColumn("greenhouse_id", F.trim("greenhouse_id"))
        .withColumn("sensor_type", F.lower(F.trim("sensor_type")))
        .withColumn("event_ts", F.to_timestamp("timestamp"))
        .withColumn("event_date", F.date_format("event_ts", "yyyy-MM-dd"))
    )
    return rows.withColumn("validation_status", _reason_column())


def split_valid(checked_df):
    """Return (good rows for Silver, bad rows for quarantine)."""
    good = checked_df.filter("validation_status = 'valid'").select(*SILVER_COLUMNS)
    bad = checked_df.filter("validation_status <> 'valid'").select(
        "raw_value",
        "validation_status",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        "ingested_at",
        F.current_date().alias("rejected_date"),
    )
    return good, bad


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--from-date", help="only read Bronze from this date (YYYY-MM-DD)")
    args = parser.parse_args()

    spark = build_spark("silver-writer")
    checked = prepare_silver(envelope_to_rows(read_bronze(spark, args.from_date))).cache()
    good, bad = split_valid(checked)
    n_good, n_bad = good.count(), bad.count()

    if n_bad:
        bad.write.mode("append").partitionBy("rejected_date").parquet(QUARANTINE_PATH)
    if n_good:
        good.write.format("hudi").options(**silver_options()).mode("append").save(SILVER_PATH)

    print(f"Silver: {n_good} valid rows upserted, {n_bad} rows sent to quarantine")
    checked.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
