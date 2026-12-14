"""Inspect Hudi tables with Spark; run inside spark-runner or spark-submit."""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from config.settings import configure_logging, get_settings
from lakehouse.hudi.table_config import (
    GOLD_ALERTS_TABLE,
    GOLD_HOURLY_TABLE,
    GOLD_PREDICTIONS_TABLE,
    SILVER_TABLE,
)

logger = logging.getLogger(__name__)

TABLES: tuple[str, ...] = (
    SILVER_TABLE,
    GOLD_HOURLY_TABLE,
    GOLD_ALERTS_TABLE,
    GOLD_PREDICTIONS_TABLE,
)


def main() -> None:
    """Print schemas and row counts for all Silver and Gold Hudi tables."""
    configure_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Inspect Hudi table schemas and counts.")
    parser.add_argument("--base-path", default=settings.hudi_base_path)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("hudi-inspect").getOrCreate()
    try:
        for name in TABLES:
            path = f"{args.base_path}/{name}"
            try:
                table_df = spark.read.format("hudi").load(path)
                logger.info("Inspecting Hudi table %s", name)
                table_df.printSchema()
                logger.info("%s rows=%d", name, table_df.count())
            except Exception as exc:
                logger.warning("%s: unavailable (%s)", name, exc)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
