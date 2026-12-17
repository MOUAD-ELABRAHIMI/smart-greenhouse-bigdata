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

JSON export for the dashboard (MinIO only):

    gold/
    ├── greenhouse_hourly/data.json
    ├── alerts/data.json
    └── predictions/data.json

Each data.json is a list of rows: [{"greenhouse_id": "GH01", ...}, ...]
Run after the Gold job:
    docker compose exec pipeline-api python -m lakehouse.hudi.gold_writer
"""

from pyspark.sql import functions as F

from lakehouse.config.lake_config import BUCKET, GOLD_BASE, SILVER_PATH, build_spark, s3_client
from lakehouse.hudi.table_config import GOLD_JSON_NAMES, GOLD_TABLES, gold_options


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


# --------------------------------------------------------------- JSON export
def json_key(table_name):
    """MinIO key of the JSON file, for example gold/alerts/data.json."""
    return f"gold/{GOLD_JSON_NAMES[table_name]}/data.json"


def hudi_table_exists(spark, path):
    """True if a Hudi table was already written at this path."""
    jvm = spark._jvm
    props = jvm.org.apache.hadoop.fs.Path(f"{path}/.hoodie/hoodie.properties")
    return props.getFileSystem(spark._jsc.hadoopConfiguration()).exists(props)


def to_json_array(df):
    """DataFrame -> one JSON text: a list of rows. Hudi meta columns are removed.

    Gold tables are small (a few thousand rows), so it is safe to
    bring them to the driver and write one single file.
    """
    keep = [c for c in df.columns if not c.startswith("_hoodie_")]
    rows = df.select(*keep).toJSON().collect()
    return "[" + ",".join(rows) + "]", len(rows)


def export_gold_json(spark):
    """Write gold/<name>/data.json in MinIO for every Gold table that exists."""
    s3 = s3_client()
    for table_name in GOLD_TABLES:
        path = gold_path(table_name)
        key = json_key(table_name)
        if not hudi_table_exists(spark, path):
            print(f"{table_name}: not created yet, {key} not written")
            continue
        text, n_rows = to_json_array(spark.read.format("hudi").load(path))
        s3.put_object(
            Bucket=BUCKET, Key=key, Body=text.encode("utf-8"), ContentType="application/json"
        )
        print(f"{table_name}: {n_rows} rows -> s3://{BUCKET}/{key}")


def main():
    spark = build_spark("gold-json-export")
    export_gold_json(spark)
    spark.stop()


if __name__ == "__main__":
    main()
