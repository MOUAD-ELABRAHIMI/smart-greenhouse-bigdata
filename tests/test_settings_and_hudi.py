"""Unit tests for central settings loading and Hudi table configuration."""

from __future__ import annotations

import pytest

from config.settings import Settings, get_settings
from lakehouse.hudi.table_config import (
    SILVER_RECORD_KEY,
    SILVER_TABLE,
    hudi_options,
    silver_hudi_options,
)


def test_settings_from_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify environment variables override default settings values."""
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:19092")
    monkeypatch.setenv("MINIO_BUCKET", "custom-bucket")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        assert settings.kafka_bootstrap_servers == "broker:19092"
        assert settings.minio_bucket == "custom-bucket"
    finally:
        get_settings.cache_clear()


def test_settings_defaults() -> None:
    """Verify Settings.from_env populates expected non-empty defaults."""
    settings = Settings.from_env()
    assert settings.kafka_topic_sensor_measurements
    assert settings.hudi_base_path.endswith("/hudi")


@pytest.mark.parametrize("table_type", ["COPY_ON_WRITE", "MERGE_ON_READ"])
def test_hudi_options_modes(table_type: str) -> None:
    """Verify Hudi writer options include record key, precombine, and table type."""
    opts = hudi_options("silver_sensor_measurements", "event_id", table_type=table_type)
    assert opts["hoodie.table.name"] == "silver_sensor_measurements"
    assert opts["hoodie.datasource.write.recordkey.field"] == "event_id"
    assert opts["hoodie.datasource.write.precombine.field"] == "precombine_ts"
    assert opts["hoodie.datasource.write.table.type"] == table_type


def test_silver_hudi_options_uses_mor_and_compaction() -> None:
    """Verify Silver Hudi options use MERGE_ON_READ, composite key, and inline compaction."""
    opts = silver_hudi_options()
    assert opts["hoodie.table.name"] == SILVER_TABLE
    assert opts["hoodie.datasource.write.table.type"] == "MERGE_ON_READ"
    assert opts["hoodie.datasource.write.recordkey.field"] == SILVER_RECORD_KEY
    assert opts["hoodie.compact.inline"] == "true"
    assert opts["hoodie.compact.inline.max.delta.commits"] == "5"
