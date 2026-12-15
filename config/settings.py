"""Central runtime settings and logging configuration loaded from environment."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Settings:
    """Immutable application settings resolved from environment variables."""

    mqtt_broker_host: str
    mqtt_broker_port: int
    mqtt_topic_prefix: str
    simulator_interval_seconds: float
    kafka_bootstrap_servers: str
    kafka_topic_sensor_measurements: str
    kafka_topic_dlq: str
    kafka_partitions: int
    kafka_bronze_group_id: str
    bronze_batch_size: int
    bronze_flush_interval_seconds: float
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
    dlq_stream_path: str
    dlq_stream_checkpoint: str
    silver_alerts_checkpoint: str
    alert_rules_path: str
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        """Build settings from environment variables with local defaults."""
        return cls(
            mqtt_broker_host=os.getenv("MQTT_BROKER_HOST", "mosquitto"),
            mqtt_broker_port=int(os.getenv("MQTT_BROKER_PORT", "1883")),
            mqtt_topic_prefix=os.getenv("MQTT_TOPIC_PREFIX", "serres"),
            simulator_interval_seconds=float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "2.0")),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            kafka_topic_sensor_measurements=os.getenv(
                "KAFKA_TOPIC_SENSOR_MEASUREMENTS",
                "mesures_serre",
            ),
            kafka_topic_dlq=os.getenv("KAFKA_TOPIC_DLQ", "mesures_serre_dlq"),
            kafka_partitions=int(os.getenv("KAFKA_PARTITIONS", "3")),
            kafka_bronze_group_id=os.getenv("KAFKA_BRONZE_GROUP_ID", "smart-greenhouse-bronze-v1"),
            bronze_batch_size=int(os.getenv("BRONZE_BATCH_SIZE", "100")),
            bronze_flush_interval_seconds=float(os.getenv("BRONZE_FLUSH_INTERVAL_SECONDS", "10.0")),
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
            dlq_stream_path=os.getenv(
                "DLQ_STREAM_PATH",
                "/opt/smart-greenhouse/data/dlq/streaming_malformed",
            ),
            dlq_stream_checkpoint=os.getenv(
                "DLQ_STREAM_CHECKPOINT",
                "/opt/smart-greenhouse/data/checkpoints/dlq",
            ),
            silver_alerts_checkpoint=os.getenv(
                "SILVER_ALERTS_CHECKPOINT",
                "/opt/smart-greenhouse/data/checkpoints/silver_alerts",
            ),
            alert_rules_path=os.getenv(
                "ALERT_RULES_PATH",
                "/opt/smart-greenhouse/config/alert_rules.yml",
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
