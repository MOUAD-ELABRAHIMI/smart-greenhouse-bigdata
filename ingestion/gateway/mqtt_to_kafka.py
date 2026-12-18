"""Bridge Mosquitto MQTT sensor topics into Kafka with validation and DLQ routing."""

from __future__ import annotations

import json
import logging
import signal
import time
from datetime import datetime, timezone
from typing import Any

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config.settings import configure_logging, get_settings
from ingestion.schemas.event import validate_event

logger = logging.getLogger(__name__)


def parse_mqtt_topic(topic: str, prefix: str = "serres") -> tuple[str, str]:
    """Extract (greenhouse_id, sensor_type) from `<prefix>/<greenhouse_id>/capteurs/<sensor_type>`."""
    parts = topic.strip("/").split("/")
    if len(parts) != 4 or parts[0] != prefix or parts[2] != "capteurs":
        raise ValueError(f"unexpected MQTT topic format: {topic}")
    greenhouse_id, sensor_type = parts[1], parts[3]
    if not greenhouse_id or not sensor_type:
        raise ValueError(f"empty identifier in MQTT topic: {topic}")
    return greenhouse_id, sensor_type


def ensure_kafka_topics(bootstrap_servers: str, topics: list[tuple[str, int]]) -> None:
    """Create required Kafka topics with explicit partition counts if missing."""
    for attempt in range(10):
        admin: KafkaAdminClient | None = None
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers.split(","))
            existing = set(admin.list_topics())
            to_create = [
                NewTopic(name=name, num_partitions=partitions, replication_factor=1)
                for name, partitions in topics
                if name not in existing
            ]
            if to_create:
                try:
                    admin.create_topics(new_topics=to_create, validate_only=False)
                    logger.info("Created Kafka topics: %s", [t.name for t in to_create])
                except TopicAlreadyExistsError:
                    pass
            return
        except Exception as exc:
            logger.warning("Kafka admin not ready (attempt %d/10): %s", attempt + 1, exc)
            time.sleep(2)
        finally:
            if admin is not None:
                admin.close()
    raise RuntimeError("Could not verify or create Kafka topics")


def build_kafka_producer(bootstrap_servers: str) -> KafkaProducer:
    """Create a durable KafkaProducer with strict in-flight ordering and retries."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
    )


class MqttKafkaGateway:
    """Validate incoming MQTT payloads and forward them to Kafka or DLQ."""

    def __init__(
        self,
        producer: Any,
        main_topic: str = "mesures_serre",
        dlq_topic: str = "mesures_serre_dlq",
        topic_prefix: str = "serres",
    ) -> None:
        self.producer = producer
        self.main_topic = main_topic
        self.dlq_topic = dlq_topic
        self.topic_prefix = topic_prefix
        self.forwarded_count = 0
        self.dlq_count = 0

    def _send_dlq(
        self,
        mqtt_topic: str,
        raw_text: str,
        error: str,
        key: str = "unknown",
    ) -> None:
        dlq_record = {
            "mqtt_topic": mqtt_topic,
            "raw_payload": raw_text,
            "error": error,
            "received_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        self.producer.send(self.dlq_topic, key=key, value=dlq_record).get(timeout=10)
        self.dlq_count += 1
        logger.warning(
            "Routed invalid message from %s to %s: %s", mqtt_topic, self.dlq_topic, error
        )

    def process_message(self, mqtt_topic: str, payload: bytes | str) -> bool:
        """Validate a single MQTT message and send to `mesures_serre` or `mesures_serre_dlq`."""
        raw_text = (
            payload.decode("utf-8", errors="replace")
            if isinstance(payload, (bytes, bytearray))
            else payload
        )
        try:
            greenhouse_id, sensor_type = parse_mqtt_topic(mqtt_topic, self.topic_prefix)
        except ValueError as exc:
            self._send_dlq(mqtt_topic, raw_text, str(exc))
            return False

        try:
            data = json.loads(raw_text)
            if not isinstance(data, dict):
                raise ValueError("JSON payload must be an object")
            data.setdefault("greenhouse_id", greenhouse_id)
            data.setdefault("sensor_type", sensor_type)
            if data["greenhouse_id"] != greenhouse_id or data["sensor_type"] != sensor_type:
                raise ValueError("payload greenhouse_id/sensor_type does not match MQTT topic")
            validated = validate_event(data)
        except Exception as exc:
            self._send_dlq(mqtt_topic, raw_text, str(exc), key=greenhouse_id)
            return False

        self.producer.send(
            self.main_topic,
            key=validated["greenhouse_id"],
            value=validated,
        ).get(timeout=10)
        self.forwarded_count += 1
        return True


def run_gateway() -> None:
    """Connect to Mosquitto and bridge all sensor topics into Kafka."""
    configure_logging()
    settings = get_settings()
    ensure_kafka_topics(
        settings.kafka_bootstrap_servers,
        [
            (settings.kafka_topic_sensor_measurements, settings.kafka_partitions),
            (settings.kafka_topic_dlq, 1),
        ],
    )
    producer = build_kafka_producer(settings.kafka_bootstrap_servers)
    gateway = MqttKafkaGateway(
        producer=producer,
        main_topic=settings.kafka_topic_sensor_measurements,
        dlq_topic=settings.kafka_topic_dlq,
        topic_prefix=settings.mqtt_topic_prefix,
    )

    subscription = f"{settings.mqtt_topic_prefix}/+/capteurs/+"
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mqtt-kafka-gateway")

    def on_connect(
        mqtt_client: mqtt.Client,
        _userdata: Any,
        _flags: Any,
        reason_code: Any,
        _properties: Any,
    ) -> None:
        if reason_code == 0:
            mqtt_client.subscribe(subscription, qos=1)
            logger.info("Subscribed to MQTT %s", subscription)
        else:
            logger.error("MQTT connection failed with reason_code=%s", reason_code)

    def on_message(_mqtt_client: mqtt.Client, _userdata: Any, msg: mqtt.MQTTMessage) -> None:
        gateway.process_message(msg.topic, msg.payload)

    def on_disconnect(
        _mqtt_client: mqtt.Client,
        _userdata: Any,
        _disconnect_flags: Any,
        reason_code: Any,
        _properties: Any,
    ) -> None:
        if reason_code != 0:
            logger.warning("Unexpected MQTT disconnect (reason_code=%s)", reason_code)

    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect
    client.connect(settings.mqtt_broker_host, settings.mqtt_broker_port, keepalive=60)

    def _stop(_signum: int, _frame: Any) -> None:
        client.disconnect()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        client.loop_forever()
    finally:
        producer.flush(timeout=10)
        producer.close()
        logger.info(
            "Gateway stopped (forwarded=%d, dlq=%d)",
            gateway.forwarded_count,
            gateway.dlq_count,
        )


if __name__ == "__main__":
    run_gateway()
