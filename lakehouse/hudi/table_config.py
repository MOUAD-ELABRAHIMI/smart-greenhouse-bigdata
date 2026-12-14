"""Authoritative Hudi table options shared by Spark writers."""

from __future__ import annotations

HUDI_VERSION = "1.2.1"
SILVER_TABLE = "silver_sensor_measurements"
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
