# Integration contract

This file is the shared interface owned by all four students. A schema change requires a pull request that updates this file and the affected tests.

## Kafka

- Topic: `sensor.measurements.v1`
- Key: `greenhouse_id`
- Value: UTF-8 JSON
- Consumer group for Bronze: `smart-greenhouse-bronze-v1`
- Required fields: `event_id`, `greenhouse_id`, `sensor_id`, `sensor_type`, `value`, `unit`, `timestamp`

Example:

```json
{"event_id":"uuid","greenhouse_id":"serre_01","sensor_id":"sensor_soil_01","sensor_type":"soil_moisture","value":42.7,"unit":"percent","timestamp":"2026-12-09T10:30:00Z"}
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

## Dashboard

The dashboard reads Gold datasets only. It must show the data timestamp and the last successful DAG execution. If no Gold data exists, it displays an explicit unavailable state rather than hardcoded values.
