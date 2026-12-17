"""Merge-on-Read demo: see how MoR handles an update, step by step.

1. INSERT 3 readings          -> Parquet base files are created.
2. UPDATE 1 reading           -> the change goes to a LOG file (fast write).
   - snapshot query           -> shows the NEW value (merges base + log).
   - read_optimized query     -> still shows the OLD value (base files only).
3. COMPACTION                 -> log is merged into a new base file.
   - read_optimized query     -> now shows the NEW value too.

Run:  docker compose exec pipeline-api python -m lakehouse.hudi.mor_demo
"""
from pyspark.sql import functions as F

from lakehouse.config.lake_config import DEMO_PATH, build_spark
from lakehouse.hudi.table_config import silver_options

SCHEMA = "sensor_id string, greenhouse_id string, event_ts string, value double, kafka_ts long"


def demo_options(compact_now=False):
    options = silver_options()
    options["hoodie.table.name"] = "demo_mor_measurements"
    # Steps 1-2: no compaction, so we can see the log file.
    # Step 3: compact right after the write.
    options["hoodie.compact.inline"] = "true" if compact_now else "false"
    options["hoodie.compact.inline.max.delta.commits"] = "1"
    return options


def write(spark, rows, compact_now=False, mode="append"):
    df = (
        spark.createDataFrame(rows, SCHEMA)
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("event_date", F.date_format("event_ts", "yyyy-MM-dd"))
    )
    df.write.format("hudi").options(**demo_options(compact_now)).mode(mode).save(DEMO_PATH)


def show(spark, query_type):
    print(f"--- {query_type} query ---")
    (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", query_type)
        .load(DEMO_PATH)
        .select("sensor_id", "event_ts", "value")
        .orderBy("sensor_id")
        .show(truncate=False)
    )


def list_files(spark):
    """Print the data files of the table (Parquet base files and log files)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    root = jvm.org.apache.hadoop.fs.Path(DEMO_PATH)
    fs = root.getFileSystem(conf)
    files = fs.listFiles(root, True)
    while files.hasNext():
        path = files.next().getPath().toString()
        if "/.hoodie" in path:
            continue
        name = path.split("/")[-1]
        kind = "LOG " if ".log." in name else "BASE" if name.endswith(".parquet") else None
        if kind:
            print(f"  [{kind}] {name}")


def main():
    spark = build_spark("hudi-mor-demo")
    t = "2026-12-16 10:00:00"

    print("\n=== Step 1: insert 3 readings ===")
    write(spark, [
        ("GH01-SOIL-1", "GH01", t, 41.0, 1),
        ("GH02-SOIL-1", "GH02", t, 35.0, 1),
        ("GH03-SOIL-1", "GH03", t, 18.0, 1),
    ], mode="overwrite")
    list_files(spark)

    print("\n=== Step 2: update GH03 (same key, newer kafka_ts) ===")
    write(spark, [("GH03-SOIL-1", "GH03", t, 55.0, 2)])
    list_files(spark)
    show(spark, "snapshot")         # GH03 = 55.0 (new)
    show(spark, "read_optimized")   # GH03 = 18.0 (old)

    print("\n=== Step 3: same message sent again + compaction ===")
    # Same key, OLDER kafka_ts -> ignored, the newest value (55.0) stays.
    write(spark, [("GH03-SOIL-1", "GH03", t, 99.0, 1)], compact_now=True)
    list_files(spark)
    show(spark, "read_optimized")   # GH03 = 55.0 now

    spark.stop()


if __name__ == "__main__":
    main()
