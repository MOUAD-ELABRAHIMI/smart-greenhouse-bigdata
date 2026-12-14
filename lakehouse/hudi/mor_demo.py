"""Runnable Merge-on-Read Hudi comparison demonstration."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.settings import configure_logging, get_settings
from lakehouse.hudi.table_config import hudi_options

logger = logging.getLogger(__name__)


def main() -> None:
    """Write a small sample Merge-on-Read Hudi table for comparison."""
    configure_logging()
    settings = get_settings()
    output_path = f"{settings.hudi_base_path}/demo_mor_measurements"

    spark = (
        SparkSession.builder.appName("hudi-mor-demo")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .getOrCreate()
    )
    try:
        df = spark.createDataFrame(
            [("demo-1", "serre_01", 42.0, 1)],
            "event_id string, greenhouse_id string, value double, precombine_ts long",
        ).withColumn("event_date", F.current_date())
        (
            df.write.format("hudi")
            .options(
                **hudi_options(
                    "demo_mor_measurements",
                    "event_id",
                    table_type="MERGE_ON_READ",
                )
            )
            .mode("overwrite")
            .save(output_path)
        )
        logger.info("Merge-on-Read table written to %s", output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
