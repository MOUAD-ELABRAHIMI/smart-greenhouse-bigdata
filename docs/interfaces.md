# Integration contract

This file defines the shared data contract across ingestion, storage, processing, and visualization.

## MQTT

- Broker: `mosquitto:1883`
- Topic pattern: `serres/<greenhouse_id>/capteurs/<sensor_type>`
- Payload: UTF-8 JSON matching the sensor event schema below.

## Kafka

- Topic: `mesures_serre` (3 partitions by default)
- Dead-letter topic: `mesures_serre_dlq`
- Key: `greenhouse_id`
- Value: UTF-8 JSON
- Consumer group for Bronze: `smart-greenhouse-bronze-v1`
- Required fields: `event_id`, `greenhouse_id`, `sensor_id`, `sensor_type`, `value`, `unit`, `timestamp`

Example:

```json
{"event_id":"uuid","greenhouse_id":"serre_01","sensor_id":"serre_01_soil_moisture","sensor_type":"soil_moisture","value":42.7,"unit":"percent","timestamp":"2026-12-14T10:30:00Z","simulation_scenario":"normal"}
```

## Storage

- Bucket: `smart-greenhouse`
- Bronze prefix: `bronze/sensor_measurements/event_date=YYYY-MM-DD/greenhouse_id=<id>/`
- Silver Hudi table: `silver_sensor_measurements`
- Gold Hudi tables: `gold_greenhouse_hourly`, `gold_alerts`, `gold_soil_moisture_predictions`
- Record key: `event_id` for measurements; composite stable IDs for aggregates
- Precombine: `timestamp`, then `ingested_at`

## Spark and Airflow

Spark jobs accept input and output paths through environment variables. Airflow passes the same paths and the execution date. DAGs must fail loudly when an upstream contract is missing.

## Visualization

The visualization layer reads Gold/serving datasets only and must display an explicit unavailable state if no data exists rather than hardcoded values.
