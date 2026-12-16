"""Authoritative Apache Hudi table options shared by Spark writers."""

from __future__ import annotations

HUDI_VERSION = "1.2.1"
SILVER_TABLE = "silver_sensor_measurements"
SILVER_RECORD_KEY = "measurement_key"
GOLD_HOURLY_TABLE = "gold_greenhouse_hourly"
GOLD_ALERTS_TABLE = "gold_alerts"
GOLD_PREDICTIONS_TABLE = "gold_soil_moisture_predictions"


def hudi_options(
    table_name: str,
    record_key: str,
    partition_field: str = "event_date",
    table_type: str = "COPY_ON_WRITE",
) -> dict[str, str]:
    """Return standard Apache Hudi writer options for a given table configuration."""
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": "precombine_ts",
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.hive_sync.enable": "false",
    }


def silver_hudi_options(
    table_name: str = SILVER_TABLE,
    record_key: str = SILVER_RECORD_KEY,
    partition_field: str = "event_date",
    max_delta_commits: int = 5,
) -> dict[str, str]:
    """Return Merge-on-Read Hudi options with inline compaction for Silver measurements."""
    options = hudi_options(
        table_name=table_name,
        record_key=record_key,
        partition_field=partition_field,
        table_type="MERGE_ON_READ",
    )
    options.update(
        {
            "hoodie.compact.inline": "true",
            "hoodie.compact.inline.max.delta.commits": str(max_delta_commits),
            "hoodie.parquet.small.file.limit": "104857600",
        }
    )
    return options
