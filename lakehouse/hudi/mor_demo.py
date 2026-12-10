"""Runnable Merge-on-Read Hudi comparison demonstration.

Run with the same Hudi Spark package used by the batch job.
"""
from pyspark.sql import SparkSession
from lakehouse.hudi.table_config import hudi_options

spark=SparkSession.builder.appName("hudi-mor-demo").config("spark.serializer","org.apache.spark.serializer.KryoSerializer").config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension").getOrCreate()
df=spark.createDataFrame([("demo-1","serre_01",42.0,1)],"event_id string, greenhouse_id string, value double, precombine_ts long").withColumn("event_date", __import__('pyspark').sql.functions.current_date())
df.write.format("hudi").options(**hudi_options("demo_mor_measurements","event_id",table_type="MERGE_ON_READ")).mode("overwrite").save("/opt/smart-greenhouse/data/hudi/demo_mor_measurements")
print("Merge-on-Read table written to /opt/smart-greenhouse/data/hudi/demo_mor_measurements")
spark.stop()
