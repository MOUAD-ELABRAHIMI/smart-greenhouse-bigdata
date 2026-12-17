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
- precombine  = kafka_ts (time the message reached Kafka)
    -> if the same reading comes twice, the newest Kafka message wins.
- partitions  = greenhouse_id / event_date
"""

HUDI_VERSION = "1.2.1"

SILVER_TABLE = "silver_sensor_measurements"
GOLD_HOURLY_TABLE = "gold_greenhouse_hourly"
GOLD_ALERTS_TABLE = "gold_alerts"
GOLD_PREDICTIONS_TABLE = "gold_soil_moisture_predictions"

SILVER_RECORD_KEY = "sensor_id,event_ts"
SILVER_PRECOMBINE = "kafka_ts"
SILVER_PARTITIONS = "greenhouse_id,event_date"

# Gold tables: record key of each table (precombine = updated_at for all).
GOLD_TABLES = {
    GOLD_HOURLY_TABLE: "greenhouse_id,hour_start",
    GOLD_ALERTS_TABLE: "greenhouse_id,sensor_id,event_ts,alert_type",
    GOLD_PREDICTIONS_TABLE: "greenhouse_id,prediction_ts",
}
GOLD_PRECOMBINE = "updated_at"

# JSON export for the dashboard: one file per Gold table in MinIO,
# at gold/<name>/data.json (outside the Hudi table folders).
GOLD_JSON_NAMES = {
    GOLD_HOURLY_TABLE: "greenhouse_hourly",
    GOLD_ALERTS_TABLE: "alerts",
    GOLD_PREDICTIONS_TABLE: "predictions",
}
GOLD_PARTITIONS = "greenhouse_id"

# Small numbers so Spark stays inside the 6 GB Docker limit.
_SMALL_PARALLELISM = {
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.insert.shuffle.parallelism": "2",
    "hoodie.bulkinsert.shuffle.parallelism": "2",
}


def _base_options(table_name, table_type, record_key, precombine, partitions):
    keygen = (
        "org.apache.hudi.keygen.ComplexKeyGenerator"
        if "," in record_key or "," in partitions
        else "org.apache.hudi.keygen.SimpleKeyGenerator"
    )
    options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.table.ordering.fields": precombine,  # new name in Hudi 1.1+
        # Keep the row with the biggest precombine value (newest Kafka message)
        "hoodie.record.merge.mode": "EVENT_TIME_ORDERING",
        "hoodie.datasource.write.partitionpath.field": partitions,
        "hoodie.datasource.write.keygenerator.class": keygen,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.hive_sync.enable": "false",
        # Remove duplicates inside one batch before the upsert
        "hoodie.combine.before.upsert": "true",
    }
    options.update(_SMALL_PARALLELISM)
    return options


def silver_options():
    """Options for the Silver MoR table."""
    options = _base_options(
        SILVER_TABLE, "MERGE_ON_READ",
        SILVER_RECORD_KEY, SILVER_PRECOMBINE, SILVER_PARTITIONS,
    )
    # Compaction: merge log files into Parquet after every 5 writes.
    # Done inside the write job, so no extra service is needed.
    options.update({
        "hoodie.compact.inline": "true",
        "hoodie.compact.inline.max.delta.commits": "5",
        # Keep only the last 10 commits of old file versions
        "hoodie.cleaner.commits.retained": "10",
    })
    return options


def gold_options(table_name):
    """Options for one Gold CoW table."""
    if table_name not in GOLD_TABLES:
        raise ValueError(f"Unknown Gold table: {table_name}")
    return _base_options(
        table_name, "COPY_ON_WRITE",
        GOLD_TABLES[table_name], GOLD_PRECOMBINE, GOLD_PARTITIONS,
    )


def hudi_options(table_name, record_key, partition_field="event_date",
                 table_type="COPY_ON_WRITE"):
    """Old helper, kept so existing Spark code still works.

    New code should use silver_options() or gold_options().
    """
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
