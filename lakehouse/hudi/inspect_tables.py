"""Show the state of the lake: Bronze, Silver and Gold.

For each Hudi table: table type, number of rows, partitions and last commits.

Run:  docker compose exec pipeline-api python -m lakehouse.hudi.inspect_tables
"""
from pyspark.sql import functions as F

from lakehouse.config.lake_config import BRONZE_PATH, SILVER_PATH, build_spark
from lakehouse.hudi.gold_writer import gold_path
from lakehouse.hudi.table_config import GOLD_TABLES, SILVER_TABLE


def inspect_bronze(spark):
    print("\n=== bronze/sensor_measurements (Parquet) ===")
    try:
        df = spark.read.parquet(BRONZE_PATH)
        print(f"rows = {df.count()}")
        df.groupBy("ingest_date").count().orderBy("ingest_date").show(truncate=False)
    except Exception as exc:  # table not created yet
        print(f"not available ({type(exc).__name__})")


def read_table_type(spark, path):
    """Read hoodie.table.type from <table>/.hoodie/hoodie.properties."""
    jvm = spark._jvm
    props_path = jvm.org.apache.hadoop.fs.Path(f"{path}/.hoodie/hoodie.properties")
    fs = props_path.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = fs.open(props_path)
    props = jvm.java.util.Properties()
    props.load(stream)
    stream.close()
    return props.getProperty("hoodie.table.type", "unknown")


def inspect_hudi(spark, name, path):
    print(f"\n=== {name} (Hudi) ===")
    try:
        df = spark.read.format("hudi").load(path).cache()
    except Exception as exc:
        print(f"not available ({type(exc).__name__})")
        return
    print(f"type = {read_table_type(spark, path)}")
    print(f"rows = {df.count()}")
    df.groupBy("_hoodie_partition_path").count().orderBy("_hoodie_partition_path") \
        .show(20, truncate=False)
    print("last 5 commits with data:")
    df.groupBy("_hoodie_commit_time").count() \
        .orderBy(F.desc("_hoodie_commit_time")).show(5, truncate=False)
    df.unpersist()


def main():
    spark = build_spark("hudi-inspect")
    inspect_bronze(spark)
    inspect_hudi(spark, SILVER_TABLE, SILVER_PATH)
    for table in GOLD_TABLES:
        inspect_hudi(spark, table, gold_path(table))
    spark.stop()


if __name__ == "__main__":
    main()
