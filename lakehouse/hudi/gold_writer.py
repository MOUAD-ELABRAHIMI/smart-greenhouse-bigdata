"""Helpers to read Silver and to write Gold Hudi tables.

The Spark job (Student 3) computes the Gold data, then calls write_gold().
This keeps all storage rules (paths, keys, partitions) in the lakehouse module.

Example (inside the Spark job):

    from lakehouse.hudi.gold_writer import read_silver, write_gold
    from lakehouse.hudi.table_config import GOLD_HOURLY_TABLE

    silver = read_silver(spark)
    hourly = ...   # needs columns greenhouse_id, hour_start, ...
    write_gold(hourly, GOLD_HOURLY_TABLE)

Needed columns for each Gold table:
- gold_greenhouse_hourly         : greenhouse_id, hour_start
- gold_alerts                    : greenhouse_id, sensor_id, event_ts, alert_type
- gold_soil_moisture_predictions : greenhouse_id, prediction_ts
`updated_at` is added here if it is missing.
"""
from pyspark.sql import functions as F

from lakehouse.config.lake_config import GOLD_BASE, SILVER_PATH
from lakehouse.hudi.table_config import GOLD_TABLES, gold_options


def gold_path(table_name):
    return f"{GOLD_BASE}/{table_name}"


def read_silver(spark, read_optimized=False):
    """Read Silver.

    read_optimized=False (snapshot): newest data, merges log files (slower).
    read_optimized=True : only compacted Parquet files (faster, can be a bit old).
    """
    query_type = "read_optimized" if read_optimized else "snapshot"
    return (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", query_type)
        .load(SILVER_PATH)
    )


def write_gold(df, table_name):
    """Upsert a DataFrame into one Gold CoW table."""
    needed = GOLD_TABLES[table_name].split(",") + ["greenhouse_id"]
    missing = [c for c in needed if c not in df.columns]
    if missing:
        raise ValueError(f"{table_name}: missing columns {missing}")
    if "updated_at" not in df.columns:
        df = df.withColumn("updated_at", F.current_timestamp())
    df.write.format("hudi").options(**gold_options(table_name)).mode("append").save(
        gold_path(table_name)
    )
