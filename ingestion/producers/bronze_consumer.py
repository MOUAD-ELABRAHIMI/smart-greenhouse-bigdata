"""Bounded Kafka consumer that persists original events as Bronze JSONL objects."""
import argparse, json, os, time
from datetime import datetime, timezone
from ingestion.schemas.event import validate_event
from kafka import KafkaConsumer
import boto3
from botocore.client import Config

def main():
    p=argparse.ArgumentParser(); p.add_argument("--max-messages", type=int, default=100); args=p.parse_args()
    consumer=KafkaConsumer(os.getenv("KAFKA_TOPIC_SENSOR_MEASUREMENTS","sensor.measurements.v1"), bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS","kafka:9092"), group_id="smart-greenhouse-bronze-v1", auto_offset_reset="earliest", enable_auto_commit=True, value_deserializer=lambda v: json.loads(v.decode()))
    s3=boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT","http://minio:9000"), aws_access_key_id=os.getenv("MINIO_ROOT_USER","greenhouse"), aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD","greenhouse-secret-change-me"), config=Config(signature_version="s3v4"), region_name="us-east-1")
    bucket=os.getenv("MINIO_BUCKET","smart-greenhouse"); count=0
    for message in consumer:
        event=validate_event(message.value); day=event["timestamp"][:10]; key=f"bronze/sensor_measurements/event_date={day}/batch-{int(time.time())}-{message.offset}.jsonl"
        event["ingested_at"]=datetime.now(timezone.utc).isoformat().replace("+00:00","Z")
        s3.put_object(Bucket=bucket, Key=key, Body=(json.dumps(event)+"\n").encode())
        count += 1
        if count >= args.max_messages: break
    consumer.close(); print(f"Bronze persisted {count} events")

if __name__ == "__main__": main()
