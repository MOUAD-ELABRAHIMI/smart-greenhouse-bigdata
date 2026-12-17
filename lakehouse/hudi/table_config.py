"""Hudi table options for the Silver and Gold layers.

Design:
- Silver  = Merge-on-Read (MoR). Many small upserts arrive often.
            MoR writes them fast into log files; compaction merges them later.
- Gold    = Copy-on-Write (CoW). Small tables, read often by the dashboard.
            CoW gives simple and fast reads.

Silver key rules:
- record key  = sensor_id + event_ts
    -> keeps the full history of each sensor,
    -> a message sent twice (same sensor, same time) is stored only once.
- precombine  = the newest value wins:
    -> kafka_ts (Kafka time) in lakehouse/hudi/silver_writer.py,
    -> precombine_ts (event time) in the Spark jobs of Student 3.
- partitions  = greenhouse_id / event_date

The Spark jobs (spark/transformations/process_batch.py and
spark/streaming/bronze_stream.py) use silver_hudi_options() and hudi_options().
Their names and signatures must not change.
"""

from __future__ import annotations

HUDI_VERSION = "1.2.1"

SILVER_TABLE = "silver_sensor_measurements"
GOLD_HOURLY_TABLE = "gold_greenhouse_hourly"
GOLD_ALERTS_TABLE = "gold_alerts"
GOLD_PREDICTIONS_TABLE = "gold_soil_moisture_predictions"

SILVER_RECORD_KEY = "sensor_id,event_ts"
SILVER_PARTITIONS = "greenhouse_id,event_date"
SILVER_PRECOMBINE = "kafka_ts"          # used by silver_writer.py
SPARK_PRECOMBINE = "precombine_ts"      # used by the Spark jobs

# Gold tables written by lakehouse/hudi/gold_writer.py (precombine = updated_at).
GOLD_TABLES = {
    GOLD_HOURLY_TABLE: "greenhouse_id,hour_start",
    GOLD_ALERTS_TABLE: "greenhouse_id,sensor_id,event_ts,alert_type",
    GOLD_PREDICTIONS_TABLE: "greenhouse_id,prediction_ts",
}
GOLD_PRECOMBINE = "updated_at"
GOLD_PARTITIONS = "greenhouse_id"

# JSON export for the dashboard: one file per Gold table in MinIO,
# at gold/<name>/data.json (outside the Hudi table folders).
GOLD_JSON_NAMES = {
    GOLD_HOURLY_TABLE: "greenhouse_hourly",
    GOLD_ALERTS_TABLE: "alerts",
    GOLD_PREDICTIONS_TABLE: "predictions",
}

# Small numbers so Spark stays inside the 6 GB Docker limit.
_SMALL_PARALLELISM = {
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.insert.shuffle.parallelism": "2",
    "hoodie.bulkinsert.shuffle.parallelism": "2",
}


def _key_generator(record_key: str, partitions: str) -> str:
    if "," in record_key or "," in partitions:
        return "org.apache.hudi.keygen.ComplexKeyGenerator"
    return "org.apache.hudi.keygen.SimpleKeyGenerator"


def hudi_options(
    table_name: str,
    record_key: str,
    partition_field: str = "event_date",
    table_type: str = "COPY_ON_WRITE",
    precombine: str = SPARK_PRECOMBINE,
) -> dict[str, str]:
    """Return the basic Hudi writer options for one table."""
    options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.table.ordering.fields": precombine,  # new name in Hudi 1.1+
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.keygenerator.class": _key_generator(record_key, partition_field),
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.hive_sync.enable": "false",
        # Keep the row with the biggest precombine value (the newest one)
        "hoodie.record.merge.mode": "EVENT_TIME_ORDERING",
        # Remove duplicates inside one batch before the upsert
        "hoodie.combine.before.upsert": "true",
    }
    options.update(_SMALL_PARALLELISM)
    return options


def silver_hudi_options(
    table_name: str = SILVER_TABLE,
    record_key: str = SILVER_RECORD_KEY,
    partition_field: str = SILVER_PARTITIONS,
    max_delta_commits: int = 5,
    precombine: str = SPARK_PRECOMBINE,
) -> dict[str, str]:
    """Return the Silver Merge-on-Read options (used by the Spark jobs).

    Needed columns: sensor_id, event_ts, greenhouse_id, event_date, and the
    precombine column (precombine_ts by default).
    """
    options = hudi_options(
        table_name=table_name,
        record_key=record_key,
        partition_field=partition_field,
        table_type="MERGE_ON_READ",
        precombine=precombine,
    )
    options.update({
        # Compaction: merge log files into Parquet after every N writes.
        # Done inside the write job, so no extra service is needed.
        "hoodie.compact.inline": "true",
        "hoodie.compact.inline.max.delta.commits": str(max_delta_commits),
        # Keep only the last 10 commits of old file versions
        "hoodie.clean.commits.retained": "10",
        # Small files under 100 MB get new rows first (fewer tiny files)
        "hoodie.parquet.small.file.limit": "104857600",
    })
    return options


def silver_options() -> dict[str, str]:
    """Silver options for lakehouse/hudi/silver_writer.py (precombine = kafka_ts)."""
    return silver_hudi_options(precombine=SILVER_PRECOMBINE)


def gold_options(table_name: str) -> dict[str, str]:
    """Options for one Gold CoW table written by gold_writer.py."""
    if table_name not in GOLD_TABLES:
        raise ValueError(f"Unknown Gold table: {table_name}")
    return hudi_options(
        table_name,
        GOLD_TABLES[table_name],
        partition_field=GOLD_PARTITIONS,
        table_type="COPY_ON_WRITE",
        precombine=GOLD_PRECOMBINE,
    )
