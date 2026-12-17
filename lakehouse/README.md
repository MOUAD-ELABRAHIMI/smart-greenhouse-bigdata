# Lakehouse module — Data Lake (MinIO) & Hudi

Owner: Student 2 — branch `feature/student-2-lakehouse`

## Layers

| Layer | Where (MinIO bucket `smart-greenhouse`) | Format | Content |
|---|---|---|---|
| Bronze | `bronze/sensor_measurements/ingest_date=.../` | Parquet, append only | Raw Kafka messages, not changed + Kafka topic, partition, offset, time |
| Quarantine | `quarantine/sensor_measurements/` | Parquet | Bad messages + the reason |
| Silver | `silver/sensor_measurements/greenhouse_id=.../event_date=.../` | **Hudi Merge-on-Read** | Clean measurements, one row per sensor reading |
| Gold | `gold/<table>/greenhouse_id=.../` | Hudi Copy-on-Write | Hourly averages, alerts, soil moisture predictions per greenhouse |
| Gold JSON | `gold/greenhouse_hourly/data.json`, `gold/alerts/data.json`, `gold/predictions/data.json` | JSON list of rows | Copy of each Gold table for the dashboard |

Gold JSON layout in MinIO (bucket `smart-greenhouse`):

```
gold/
├── greenhouse_hourly/
│   └── data.json
├── alerts/
│   └── data.json
└── predictions/
    └── data.json
```

The Hudi tables (`gold/gold_*`) are the source of truth. The `data.json` files are
rebuilt from them by `python -m lakehouse.hudi.gold_writer`.

## Silver design

- **Record key = `sensor_id` + `event_ts`**: keeps the full history of each sensor.
  A message sent twice (same sensor, same time) is stored only once.
- **Precombine = `kafka_ts`** (Kafka time, ms): if the same reading comes twice,
  the newest Kafka message wins (`EVENT_TIME_ORDERING`).
- **Partitions = `greenhouse_id` / `event_date`**: fast queries for one greenhouse and one day.
- **Why MoR?** Sensors send many small updates. MoR writes them fast into log files.
  Inline compaction merges the logs into Parquet after every 5 writes.
- **Why CoW for Gold?** Gold tables are small and read often by the dashboard. CoW reads are simple and fast.

## Files

| File | What it does |
|---|---|
| `config/lake_config.py` | All paths + one Spark session with Hudi and S3A (MinIO), 1 GB driver |
| `schemas/sensor_event.py` | JSON schema of a sensor message + valid value ranges |
| `bronze/init_bucket.py` | Creates the bucket and folders; waits for MinIO; clear error on wrong password |
| `bronze/bronze_writer.py` | Kafka -> Bronze Parquet (checkpoint = no message written twice) |
| `hudi/table_config.py` | Hudi options: `silver_options()`, `gold_options()` (old `hudi_options()` kept) |
| `hudi/silver_writer.py` | Bronze -> checks -> Silver MoR upsert; bad rows -> quarantine |
| `hudi/gold_writer.py` | `read_silver()`, `write_gold()` helpers + `export_gold_json()` (writes the 3 `data.json` files to MinIO) |
| `hudi/mor_demo.py` | Shows MoR step by step: base file, log file, snapshot vs read_optimized, compaction |
| `hudi/inspect_tables.py` | Prints type, rows, partitions and commits of every table |
| `tests/test_lakehouse.py` | Tests for options and cleaning rules (local Spark, no Docker needed) |

## How to run (inside Docker)

Run with `python -m ...` (not `spark-submit`): the Hudi, S3A and Kafka jars are
downloaded when Spark starts (internet is needed the first time).

```bash
docker compose exec pipeline-api python -m lakehouse.bronze.init_bucket
docker compose exec pipeline-api python -m lakehouse.bronze.bronze_writer      # add --continuous to keep it running
docker compose exec pipeline-api python -m lakehouse.hudi.silver_writer        # add --from-date YYYY-MM-DD
docker compose exec pipeline-api python -m lakehouse.hudi.gold_writer          # after the Gold job: writes data.json files
docker compose exec pipeline-api python -m lakehouse.hudi.inspect_tables
docker compose exec pipeline-api python -m lakehouse.hudi.mor_demo
docker compose exec pipeline-api python -m pytest lakehouse/tests -q           # needs pytest in the image
```

To test without MinIO, write to a local folder: `-e LAKE_BASE_PATH=/opt/smart-greenhouse/data/lake`.

## For the other students

- **Student 1 (ingestion):** Bronze now reads the Kafka topic directly
  (`KAFKA_TOPIC_SENSOR_MEASUREMENTS`, default `sensor.measurements.v1`).
  The JSON fields must follow `schemas/sensor_event.py`.
- **Student 3 (Spark):** to use the new tables, read Silver with `read_silver(spark)`
  and write Gold with `write_gold(df, table_name)`. Needed columns are listed in `hudi/gold_writer.py`.
  The old `hudi_options()` still works, so nothing breaks before you switch.
- **Student 4 (Airflow + dashboard):** hourly order = `bronze_writer` -> `silver_writer` -> Gold job -> `gold_writer` (JSON export).
  The dashboard reads `s3://smart-greenhouse/gold/<name>/data.json` from MinIO (a JSON list of rows).
