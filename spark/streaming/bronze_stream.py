"""Structured Streaming Kafka -> Bronze, Silver (Hudi MoR), DLQ, and raw-reading alerts."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from config.settings import configure_logging, get_settings
from lakehouse.hudi.table_config import (
    GOLD_ALERTS_TABLE,
    SILVER_TABLE,
    hudi_options,
    silver_hudi_options,
)
from spark.streaming.alert_rules import (
    AlertConfig,
    detect_silent_sensors,
    evaluate_reading,
    load_alert_config,
)

logger = logging.getLogger(__name__)

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), True),
        T.StructField("greenhouse_id", T.StringType(), True),
        T.StructField("sensor_id", T.StringType(), True),
        T.StructField("sensor_type", T.StringType(), True),
        T.StructField("value", T.DoubleType(), True),
        T.StructField("unit", T.StringType(), True),
        T.StructField("timestamp", T.StringType(), True),
        T.StructField("simulation_scenario", T.StringType(), True),
    ]
)

ALERT_SCHEMA = T.StructType(
    [
        T.StructField("alert_id", T.StringType(), False),
        T.StructField("greenhouse_id", T.StringType(), False),
        T.StructField("sensor_id", T.StringType(), False),
        T.StructField("sensor_type", T.StringType(), False),
        T.StructField("rule_id", T.StringType(), False),
        T.StructField("alert_type", T.StringType(), False),
        T.StructField("severity", T.StringType(), False),
        T.StructField("value", T.DoubleType(), False),
        T.StructField("threshold", T.DoubleType(), False),
        T.StructField("event_ts", T.TimestampType(), False),
        T.StructField("detected_at", T.TimestampType(), False),
        T.StructField("event_date", T.DateType(), False),
        T.StructField("precombine_ts", T.LongType(), False),
    ]
)


def build_spark() -> SparkSession:
    """Create a SparkSession configured for Structured Streaming and Apache Hudi."""
    return (
        SparkSession.builder.appName("smart-greenhouse-stream")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .getOrCreate()
    )


def evaluate_batch_alerts(
    spark: SparkSession,
    rows: list[Any],
    alert_config: AlertConfig,
    last_seen: dict[tuple[str, str], datetime],
) -> DataFrame:
    """Evaluate threshold and silence rules on raw micro-batch rows and return an alert DataFrame."""
    now_utc = datetime.now(timezone.utc)
    max_event_ts = now_utc
    alert_rows: list[tuple[Any, ...]] = []

    for row in rows:
        event_ts = row["event_ts"]
        if event_ts.tzinfo is None:
            event_ts = event_ts.replace(tzinfo=timezone.utc)
        if event_ts > max_event_ts:
            max_event_ts = event_ts

        key = (row["greenhouse_id"], row["sensor_id"])
        if key not in last_seen or event_ts > last_seen[key]:
            last_seen[key] = event_ts

        for rule in evaluate_reading(
            row["sensor_type"], float(row["value"]), alert_config.thresholds
        ):
            ts_tag = event_ts.strftime("%Y%m%d%H%M%S")
            alert_rows.append(
                (
                    f"{row['greenhouse_id']}_{row['sensor_id']}_{rule.rule_id}_{ts_tag}",
                    row["greenhouse_id"],
                    row["sensor_id"],
                    row["sensor_type"],
                    rule.rule_id,
                    rule.alert_type,
                    rule.severity,
                    float(row["value"]),
                    float(rule.threshold),
                    event_ts,
                    now_utc,
                    event_ts.date(),
                    int(event_ts.timestamp()),
                )
            )

    for silence_alert in detect_silent_sensors(last_seen, max_event_ts, alert_config.silence):
        ev_ts = silence_alert["event_ts"]
        ts_tag = ev_ts.strftime("%Y%m%d%H%M")
        alert_rows.append(
            (
                f"{silence_alert['greenhouse_id']}_{silence_alert['sensor_id']}_{silence_alert['rule_id']}_{ts_tag}",
                silence_alert["greenhouse_id"],
                silence_alert["sensor_id"],
                silence_alert["sensor_type"],
                silence_alert["rule_id"],
                silence_alert["alert_type"],
                silence_alert["severity"],
                float(silence_alert["value"]),
                float(silence_alert["threshold"]),
                ev_ts,
                now_utc,
                ev_ts.date(),
                int(ev_ts.timestamp()),
            )
        )

    return spark.createDataFrame(alert_rows, schema=ALERT_SCHEMA)


def main() -> None:
    """Run Structured Streaming queries for Bronze, Silver MoR, DLQ, and real-time alerts."""
    configure_logging()
    settings = get_settings()
    alert_config = load_alert_config(settings.alert_rules_path)
    spark = build_spark()
    last_seen: dict[tuple[str, str], datetime] = {}

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic_sensor_measurements)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = raw_kafka.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
    ).withColumn("event_ts", F.to_timestamp("event.timestamp"))

    is_valid = (
        F.col("event").isNotNull()
        & F.col("event.event_id").isNotNull()
        & F.col("event.greenhouse_id").isNotNull()
        & F.col("event.sensor_id").isNotNull()
        & F.col("event.sensor_type").isNotNull()
        & F.col("event.value").isNotNull()
        & F.col("event_ts").isNotNull()
    )

    malformed = parsed.filter(~is_valid).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "raw_value",
        F.current_timestamp().alias("detected_at"),
    )

    valid = (
        parsed.filter(is_valid)
        .select(
            "event.*",
            "event_ts",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        )
        .withWatermark("event_ts", "2 minutes")
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("precombine_ts", F.col("event_ts").cast("long"))
        .withColumn(
            "measurement_key",
            F.concat_ws("|", F.col("greenhouse_id"), F.col("sensor_id"), F.col("timestamp")),
        )
    )

    dlq_query = (
        malformed.writeStream.format("json")
        .option("path", settings.dlq_stream_path)
        .option("checkpointLocation", settings.dlq_stream_checkpoint)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    bronze_query = (
        valid.writeStream.format("json")
        .partitionBy("event_date")
        .option("path", settings.bronze_stream_path)
        .option("checkpointLocation", settings.bronze_stream_checkpoint)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    def process_silver_and_alerts(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        deduped = batch_df.dropDuplicates(["measurement_key"])
        silver_cols = [
            "event_id",
            "greenhouse_id",
            "sensor_id",
            "sensor_type",
            "value",
            "unit",
            "timestamp",
            "simulation_scenario",
            "ingested_at",
            "event_ts",
            "event_date",
            "hour",
            "precombine_ts",
            "measurement_key",
        ]
        silver_df = (
            deduped.withColumn(
                "ingested_at",
                F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
            )
            .withColumn("hour", F.date_trunc("hour", "event_ts"))
            .select(*silver_cols)
        )
        (
            silver_df.write.format("hudi")
            .options(**silver_hudi_options(SILVER_TABLE))
            .mode("append")
            .save(f"{settings.hudi_base_path}/{SILVER_TABLE}")
        )

        rows = deduped.select(
            "greenhouse_id",
            "sensor_id",
            "sensor_type",
            "value",
            "event_ts",
        ).collect()
        alerts_df = evaluate_batch_alerts(spark, rows, alert_config, last_seen)
        alert_count = alerts_df.count()
        if alert_count > 0:
            (
                alerts_df.write.format("hudi")
                .options(**hudi_options(GOLD_ALERTS_TABLE, "alert_id", "event_date"))
                .mode("append")
                .save(f"{settings.hudi_base_path}/{GOLD_ALERTS_TABLE}")
            )
            alert_export = alerts_df.select(
                "greenhouse_id",
                F.date_format(
                    F.date_trunc("hour", F.col("event_ts")),
                    "yyyy-MM-dd'T'HH:mm:ss'Z'",
                ).alias("hour"),
                F.lower(F.col("alert_type")).alias("alert_type"),
                "value",
                "threshold",
            )
            alert_export.coalesce(1).write.mode("append").json(f"{settings.gold_export_dir}/alerts")
            logger.info("Batch %d triggered %d raw-reading alerts", batch_id, alert_count)

    silver_alerts_query = (
        valid.writeStream.foreachBatch(process_silver_and_alerts)
        .option("checkpointLocation", settings.silver_alerts_checkpoint)
        .trigger(processingTime="5 seconds")
        .start()
    )

    logger.info(
        "Started streaming queries (dlq=%s, bronze=%s, silver_alerts=%s)",
        dlq_query.id,
        bronze_query.id,
        silver_alerts_query.id,
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
