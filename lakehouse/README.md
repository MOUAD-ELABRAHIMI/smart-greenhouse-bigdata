# Lakehouse module — Data Lake (MinIO) & Hudi

Owner: Student 2 — branch `feat/lakehouse`

## Layers

| Layer | Where (MinIO bucket `smart-greenhouse`) | Format | Content |
|---|---|---|---|
| Bronze | `bronze/sensor_measurements/event_date=.../part-*.jsonl` | JSONL, append only | Original message (`raw_payload`) + Kafka topic, partition, offset, key, time |
| Bronze quarantine | `quarantine/bronze_rejected/ingest_date=.../` | JSONL | Bad Kafka messages + the reason (never lost) |
| Silver | `silver_sensor_measurements` (Hudi) | **Hudi Merge-on-Read** | Clean measurements, one row per sensor reading |
| Silver quarantine | `quarantine/silver_rejected/` | Parquet | Rows refused by `silver_writer.py` + the reason |
| Gold | `gold_greenhouse_hourly`, `gold_alerts`, `gold_soil_moisture_predictions` (Hudi) | Hudi Copy-on-Write | Hourly averages, alerts, soil moisture predictions per greenhouse |
| Gold JSON | `gold/greenhouse_hourly/data.json`, `gold/alerts/data.json`, `gold/predictions/data.json` | JSON list of rows | Copy of each Gold table for the dashboard |

Bronze must stay **JSONL**: the Spark job `spark/transformations/process_batch.py`
reads the `.jsonl` files from `bronze/` in MinIO.

## Silver design (in `hudi/table_config.py`)

- **Record key = `sensor_id` + `event_ts`**: keeps the full history of each sensor.
  A message sent twice (same sensor, same time) is stored only once.
- **Precombine (newest wins, `EVENT_TIME_ORDERING`)**:
  `kafka_ts` (Kafka time) in `silver_writer.py`, `precombine_ts` in the Spark jobs.
- **Partitions = `greenhouse_id` / `event_date`**: fast queries for one greenhouse and one day.
- **Why MoR?** Sensors send many small updates. MoR writes them fast into log files.
  Inline compaction merges the logs into Parquet after every 5 writes.
- **Why CoW for Gold?** Gold tables are small and read often by the dashboard.

The Spark jobs use `silver_hudi_options()`, so they get this design without code changes.

## Files

| File | What it does |
|---|---|
| `config/lake_config.py` | All MinIO paths + one Spark session with Hudi and S3A (MinIO), 1 GB driver |
| `schemas/sensor_event.py` | JSON schema of a sensor message + valid value ranges |
| `bronze/init_bucket.py` | Creates the bucket and folders; waits for MinIO; clear error on wrong password |
| `bronze/bronze_writer.py` | Always-running Kafka -> Bronze JSONL writer (service `bronze-writer`), bad messages -> quarantine |
| `hudi/table_config.py` | `hudi_options()`, `silver_hudi_options()` (Spark jobs), `silver_options()`, `gold_options()` |
| `hudi/silver_writer.py` | Bronze JSONL -> checks -> Silver MoR upsert on MinIO; bad rows -> quarantine |
| `hudi/gold_writer.py` | `read_silver()`, `write_gold()` + `export_gold_json()` (the 3 `data.json` files) |
| `hudi/mor_demo.py` | Shows MoR step by step: base file, log file, snapshot vs read_optimized, compaction |
| `hudi/inspect_tables.py` | Prints type, rows, partitions and commits of every table |
| `tests/test_lakehouse.py` | Local tests (not in Git); team tests are in `tests/test_bronze_writer.py` and `tests/test_settings_and_hudi.py` |

## How to run (inside Docker)

Run Spark scripts with `python -m ...` (not `spark-submit`): the Hudi and S3A jars are
downloaded when Spark starts (internet is needed the first time).

```bash
docker compose exec pipeline-api python -m lakehouse.bronze.init_bucket
docker compose up -d bronze-writer                                              # Bronze, always running
docker compose exec pipeline-api python -m lakehouse.bronze.bronze_writer --max-batches 3   # short test run
docker compose exec pipeline-api python -m lakehouse.hudi.silver_writer        # add --from-date YYYY-MM-DD
docker compose exec pipeline-api python -m lakehouse.hudi.gold_writer          # after the Gold job: data.json files
docker compose exec pipeline-api python -m lakehouse.hudi.inspect_tables
docker compose exec pipeline-api python -m lakehouse.hudi.mor_demo
```

## For the other students

- **Student 1 (ingestion):** messages must pass `ingestion/schemas/event.py`, or they go to
  `quarantine/bronze_rejected/`.
- **Student 3 (Spark):** keep using `silver_hudi_options(SILVER_TABLE)` and `hudi_options(...)`.
  The Silver DataFrame needs `sensor_id`, `event_ts`, `greenhouse_id`, `event_date`, `precombine_ts`.
  The Silver key and partitions changed: delete an old local Silver table once
  (`data/hudi/silver_sensor_measurements`) before the next run.
- **Student 4 (Airflow + dashboard):** Gold JSON is in MinIO at `gold/<name>/data.json` (list of rows).
