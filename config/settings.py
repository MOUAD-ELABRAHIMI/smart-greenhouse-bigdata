"""Central runtime settings and logging configuration loaded from environment."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Settings:
    """Immutable application settings resolved from environment variables."""

    kafka_bootstrap_servers: str
    kafka_topic_sensor_measurements: str
    kafka_bronze_group_id: str
    minio_endpoint: str
    minio_root_user: str
    minio_root_password: str
    minio_bucket: str
    pipeline_api_url: str
    bronze_input_glob: str
    bronze_dir: str
    hudi_base_path: str
    gold_export_dir: str
    dashboard_gold_dir: str
    bronze_stream_path: str
    bronze_stream_checkpoint: str
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        """Build settings from environment variables with local defaults."""
        return cls(
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            kafka_topic_sensor_measurements=os.getenv(
                "KAFKA_TOPIC_SENSOR_MEASUREMENTS",
                "sensor.measurements.v1",
            ),
            kafka_bronze_group_id=os.getenv("KAFKA_BRONZE_GROUP_ID", "smart-greenhouse-bronze-v1"),
            minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            minio_root_user=os.getenv("MINIO_ROOT_USER", "greenhouse"),
            minio_root_password=os.getenv("MINIO_ROOT_PASSWORD", "greenhouse-secret-change-me"),
            minio_bucket=os.getenv("MINIO_BUCKET", "smart-greenhouse"),
            pipeline_api_url=os.getenv("PIPELINE_API_URL", "http://pipeline-api:8000"),
            bronze_input_glob=os.getenv(
                "BRONZE_INPUT_GLOB",
                "/opt/smart-greenhouse/data/bronze/*.jsonl",
            ),
            bronze_dir=os.getenv("BRONZE_DIR", "/opt/smart-greenhouse/data/bronze"),
            hudi_base_path=os.getenv("HUDI_BASE_PATH", "/opt/smart-greenhouse/data/hudi"),
            gold_export_dir=os.getenv("GOLD_EXPORT_DIR", "/opt/smart-greenhouse/data/gold"),
            dashboard_gold_dir=os.getenv("DASHBOARD_GOLD_DIR", "/data/gold"),
            bronze_stream_path=os.getenv(
                "BRONZE_STREAM_PATH",
                "/opt/smart-greenhouse/data/bronze_stream",
            ),
            bronze_stream_checkpoint=os.getenv(
                "BRONZE_STREAM_CHECKPOINT",
                "/opt/smart-greenhouse/data/checkpoints/bronze_stream",
            ),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached runtime settings instance."""
    return Settings.from_env()


def configure_logging(level: str | None = None) -> None:
    """Configure root logger once with a consistent timestamped format."""
    resolved = (level or get_settings().log_level).upper()
    logging.basicConfig(
        level=getattr(logging, resolved, logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
