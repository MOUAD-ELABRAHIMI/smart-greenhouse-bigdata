"""Inspect Hudi tables with Spark; run inside spark-runner or spark-submit."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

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


def summarize_storage_files(table_dir: Path) -> tuple[int, int]:
    """Count Parquet base files and Hudi MoR delta log files under a table directory."""
    if not table_dir.exists():
        return 0, 0
    parquet_count = sum(1 for _ in table_dir.rglob("*.parquet"))
    log_count = sum(1 for p in table_dir.rglob("*.log.*") if p.is_file())
    return parquet_count, log_count


def main() -> None:
    """Print schemas, row counts, and Parquet/delta-log counts for Hudi tables."""
    configure_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Inspect Hudi table schemas and counts.")
    parser.add_argument("--base-path", default=settings.hudi_base_path)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("hudi-inspect").getOrCreate()
    try:
        for name in TABLES:
            path = f"{args.base_path}/{name}"
            parquet_files, log_files = summarize_storage_files(Path(path))
            try:
                table_df = spark.read.format("hudi").load(path)
                logger.info(
                    "Table %s: rows=%d parquet_files=%d delta_log_files=%d",
                    name,
                    table_df.count(),
                    parquet_files,
                    log_files,
                )
                table_df.printSchema()
            except Exception as exc:
                logger.warning("%s: unavailable (%s)", name, exc)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
