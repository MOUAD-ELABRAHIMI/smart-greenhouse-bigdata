"""Kafka producer with validation, bounded retries, and demo mode."""
import argparse, json, os, time
from pathlib import Path
from ingestion.schemas.event import validate_event
from ingestion.simulator.simulator import generate_events

try:
    from kafka import KafkaProducer
except ImportError:  # allows simulator tests without Kafka dependencies
    KafkaProducer = None

def publish(events, bootstrap_servers=None, topic=None, retries=5):
    if KafkaProducer is None:
        raise RuntimeError("kafka-python is required to publish to Kafka")
    bootstrap_servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = topic or os.getenv("KAFKA_TOPIC_SENSOR_MEASUREMENTS", "sensor.measurements.v1")
    producer = KafkaProducer(bootstrap_servers=bootstrap_servers.split(","), value_serializer=lambda v: json.dumps(v).encode("utf-8"), key_serializer=lambda v: v.encode("utf-8"))
    try:
        for event in events:
            validate_event(event)
            for attempt in range(retries):
                try:
                    producer.send(topic, key=event["greenhouse_id"], value=event).get(timeout=10)
                    break
                except Exception:
                    if attempt == retries - 1:
                        raise
                    time.sleep(2 ** attempt)
    finally:
        producer.flush(timeout=10)
        producer.close()

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=60)
    parser.add_argument("--greenhouses", type=int, default=3)
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--topic", default=None)
    parser.add_argument("--output", type=Path, help="Write validated JSONL instead of Kafka")
    args=parser.parse_args()
    events=list(generate_events(args.greenhouses, args.events))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text("\n".join(json.dumps(validate_event(e)) for e in events)+"\n")
    else:
        publish(events, args.bootstrap_servers, args.topic)

if __name__ == "__main__": main()
