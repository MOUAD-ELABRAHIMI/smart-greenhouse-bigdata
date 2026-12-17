"""Authoritative Apache Hudi table options shared by Spark and lakehouse writers."""

from __future__ import annotations

HUDI_VERSION = "1.2.1"

SILVER_TABLE = "silver_sensor_measurements"
SILVER_RECORD_KEY = "measurement_key"
SILVER_PARTITIONS = "greenhouse_id,event_date"
SILVER_PRECOMBINE = "kafka_ts"
SPARK_PRECOMBINE = "precombine_ts"

GOLD_HOURLY_TABLE = "gold_greenhouse_hourly"
GOLD_ALERTS_TABLE = "gold_alerts"
GOLD_PREDICTIONS_TABLE = "gold_soil_moisture_predictions"

GOLD_TABLES: dict[str, str] = {
    GOLD_HOURLY_TABLE: "greenhouse_id,hour_start",
    GOLD_ALERTS_TABLE: "greenhouse_id,sensor_id,event_ts,alert_type",
    GOLD_PREDICTIONS_TABLE: "greenhouse_id,prediction_ts",
}
GOLD_PRECOMBINE = "updated_at"
GOLD_PARTITIONS = "greenhouse_id"

GOLD_JSON_NAMES: dict[str, str] = {
    GOLD_HOURLY_TABLE: "greenhouse_hourly",
    GOLD_ALERTS_TABLE: "alerts",
    GOLD_PREDICTIONS_TABLE: "predictions",
}

_SMALL_PARALLELISM: dict[str, str] = {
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
    """Return standard Apache Hudi writer options for a given table configuration."""
    options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.table.ordering.fields": precombine,
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.keygenerator.class": _key_generator(record_key, partition_field),
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.hive_sync.enable": "false",
        "hoodie.record.merge.mode": "EVENT_TIME_ORDERING",
        "hoodie.combine.before.upsert": "true",
    }
    options.update(_SMALL_PARALLELISM)
    return options


def silver_hudi_options(
    table_name: str = SILVER_TABLE,
    record_key: str = SILVER_RECORD_KEY,
    partition_field: str = "event_date",
    max_delta_commits: int = 5,
    precombine: str = SPARK_PRECOMBINE,
) -> dict[str, str]:
    """Return Merge-on-Read Hudi options with inline compaction for Silver measurements."""
    options = hudi_options(
        table_name=table_name,
        record_key=record_key,
        partition_field=partition_field,
        table_type="MERGE_ON_READ",
        precombine=precombine,
    )
    options.update(
        {
            "hoodie.compact.inline": "true",
            "hoodie.compact.inline.max.delta.commits": str(max_delta_commits),
            "hoodie.clean.commits.retained": "10",
            "hoodie.parquet.small.file.limit": "104857600",
        }
    )
    return options


def silver_options() -> dict[str, str]:
    """Silver options for lakehouse/hudi/silver_writer.py (precombine = kafka_ts)."""
    return silver_hudi_options(
        record_key="sensor_id,event_ts",
        partition_field=SILVER_PARTITIONS,
        precombine=SILVER_PRECOMBINE,
    )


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
