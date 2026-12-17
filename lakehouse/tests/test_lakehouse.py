"""Tests for the lakehouse module.

Run:  docker compose exec pipeline-api python -m pytest lakehouse/tests -q
These tests use a plain local Spark (no Hudi, no MinIO, no Kafka).
"""
import datetime as dt
import json

import pytest

from lakehouse.hudi.table_config import (
    GOLD_ALERTS_TABLE, GOLD_HOURLY_TABLE, GOLD_JSON_NAMES, GOLD_TABLES,
    gold_options, hudi_options, silver_options,
)


# ---------------------------------------------------------------- table options
def test_silver_is_merge_on_read_with_right_key():
    o = silver_options()
    assert o["hoodie.datasource.write.table.type"] == "MERGE_ON_READ"
    assert o["hoodie.datasource.write.recordkey.field"] == "sensor_id,event_ts"
    assert o["hoodie.datasource.write.precombine.field"] == "kafka_ts"
    assert o["hoodie.datasource.write.partitionpath.field"] == "greenhouse_id,event_date"
    assert o["hoodie.datasource.write.keygenerator.class"].endswith("ComplexKeyGenerator")
    assert o["hoodie.compact.inline"] == "true"


def test_gold_is_copy_on_write_per_greenhouse():
    o = gold_options(GOLD_HOURLY_TABLE)
    assert o["hoodie.datasource.write.table.type"] == "COPY_ON_WRITE"
    assert o["hoodie.datasource.write.partitionpath.field"] == "greenhouse_id"
    assert gold_options(GOLD_ALERTS_TABLE)["hoodie.table.name"] == GOLD_ALERTS_TABLE
    with pytest.raises(ValueError):
        gold_options("not_a_table")


def test_old_helper_still_works():
    o = hudi_options("t", "event_id")
    assert o["hoodie.datasource.write.recordkey.field"] == "event_id"
    assert o["hoodie.datasource.write.table.type"] == "COPY_ON_WRITE"


# ---------------------------------------------------------------- Spark logic
@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    session = (
        pyspark.sql.SparkSession.builder.master("local[1]").appName("lakehouse-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _event(**changes):
    event = {
        "event_id": "e1", "greenhouse_id": "gh01", "sensor_id": "GH01-SOIL-1",
        "sensor_type": "soil_moisture", "value": 41.5, "unit": "%",
        "timestamp": "2026-12-16T10:00:00Z",
    }
    event.update(changes)
    return json.dumps(event)


def _bronze_df(spark, messages):
    from pyspark.sql import functions as F

    now = dt.datetime(2026, 12, 16, 10, 0, 5)
    rows = [(i, raw, "sensor.measurements.v1", 0, i, now) for i, raw in enumerate(messages)]
    df = spark.createDataFrame(
        rows, "kafka_key long, raw_value string, kafka_topic string, "
              "kafka_partition int, kafka_offset long, kafka_timestamp timestamp")
    return df.withColumn("ingested_at", F.current_timestamp())


def test_to_bronze_keeps_message_unchanged(spark):
    from lakehouse.bronze.bronze_writer import to_bronze

    raw = _event()
    kafka = spark.createDataFrame(
        [(b"k", raw.encode(), "sensor.measurements.v1", 0, 7,
          dt.datetime(2026, 12, 16, 10, 0, 5))],
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp")
    row = to_bronze(kafka).collect()[0]
    assert row.raw_value == raw
    assert row.kafka_offset == 7
    assert str(row.ingest_date) == "2026-12-16"


def test_silver_cleaning_and_quarantine(spark):
    from lakehouse.hudi.silver_writer import SILVER_COLUMNS, prepare_silver, split_valid

    messages = [
        _event(),                                        # valid
        _event(event_id="e2", value=150.0),              # out of range
        _event(event_id="e3", sensor_type="pressure"),   # unknown type
        _event(event_id="e4", sensor_id=None),           # missing field
        _event(event_id="e5", timestamp="not-a-date"),   # bad time
        "{this is not json",                             # bad JSON
    ]
    good, bad = split_valid(prepare_silver(_bronze_df(spark, messages)))

    good_rows = good.collect()
    assert len(good_rows) == 1
    g = good_rows[0]
    assert good.columns == SILVER_COLUMNS
    assert g.greenhouse_id == "GH01"          # cleaned to upper case
    assert g.event_date == "2026-12-16"
    assert g.kafka_ts == 1797415205000       # Kafka time in ms

    reasons = sorted(r.validation_status for r in bad.collect())
    assert reasons == sorted([
        "value_out_of_range:soil_moisture", "unknown_sensor_type",
        "missing:sensor_id", "bad_timestamp", "bad_json",
    ])


# ---------------------------------------------------------------- Gold JSON
def test_gold_json_layout():
    from lakehouse.hudi.gold_writer import json_key

    keys = sorted(json_key(t) for t in GOLD_TABLES)
    assert keys == [
        "gold/alerts/data.json",
        "gold/greenhouse_hourly/data.json",
        "gold/predictions/data.json",
    ]
    # JSON folders must never be inside a Hudi table folder
    assert not set(GOLD_JSON_NAMES.values()) & set(GOLD_TABLES)


def test_gold_json_is_a_list_of_rows(spark):
    from lakehouse.hudi.gold_writer import to_json_array

    df = spark.createDataFrame(
        [("20261217", "GH01", dt.datetime(2026, 12, 16, 10, 0), 24.5),
         ("20261217", "GH02", dt.datetime(2026, 12, 16, 10, 0), 31.2)],
        "_hoodie_commit_time string, greenhouse_id string, hour_start timestamp, avg_temperature double")
    text, n = to_json_array(df)
    rows = json.loads(text)
    assert n == 2 and isinstance(rows, list)
    assert rows[0]["greenhouse_id"] == "GH01"
    assert "_hoodie_commit_time" not in rows[0]
    assert json.loads(to_json_array(df.limit(0))[0]) == []
