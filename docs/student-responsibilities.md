# Student Responsibilities

The project is divided into four independent yet contract-coupled modules built around [`docs/interfaces.md`](interfaces.md).

## Student 1 — Data Ingestion and Kafka
- **Branch:** `feature/student-1-ingestion`
- **Owned directory:** `ingestion/`
- **Files:**
  - `ingestion/simulator/simulator.py` — Generates telemetry for 3 greenhouses (`serre_01`–`serre_03`), 4 sensor types (`temperature`, `air_humidity`, `soil_moisture`, `light_intensity`), and an abnormal `low_soil_moisture` (`8.0%`) scenario.
  - `ingestion/schemas/event.py` — Validates required fields, sensor units, numeric values, and UTC ISO-8601 timestamps.
  - `ingestion/producers/kafka_producer.py` — Publishes validated events to Kafka topic `sensor.measurements.v1` with `greenhouse_id` partitioning and exponential-backoff retries.
  - `ingestion/producers/bronze_consumer.py` — Consumes from Kafka (`smart-greenhouse-bronze-v1`) and archives raw JSONL objects to MinIO.
  - `ingestion/tests/test_event_contract.py`, `ingestion/tests/test_simulator.py` — Unit tests for schema contract and simulator scenarios.

## Student 2 — Data Lake and Lakehouse
- **Branch:** `feature/student-2-lakehouse`
- **Owned directory:** `lakehouse/`
- **Files:**
  - `lakehouse/bronze/init_bucket.py` — Creates MinIO bucket `smart-greenhouse` and Medallion prefix markers (`bronze/`, `silver/`, `gold/`).
  - `lakehouse/hudi/table_config.py` — Shared Apache Hudi `1.2.1` Copy-on-Write options (`recordkey`, `precombine_ts`, `event_date` hive-style partitioning).
  - `lakehouse/hudi/mor_demo.py` — Merge-on-Read (`MERGE_ON_READ`) Hudi comparison demonstration.
  - `lakehouse/hudi/inspect_tables.py` — Spark inspection script printing schemas and row counts for Silver and Gold Hudi tables.

## Student 3 — Spark Processing and Machine Learning
- **Branch:** `feature/student-3-spark-ml`
- **Owned directory:** `spark/`
- **Files:**
  - `spark/config/spark-defaults.conf` — Kryo serializer and Hudi Spark SQL catalog extensions.
  - `spark/transformations/process_batch.py` — Syncs Bronze JSONL from MinIO, validates/deduplicates by `event_id`, writes `silver_sensor_measurements`, computes `gold_greenhouse_hourly` & `gold_alerts`, trains a `RandomForestRegressor`, exports Gold JSON views (`rmse`, `mae`, `r2`).
  - `spark/streaming/bronze_stream.py` — Structured Streaming job reading Kafka topic `sensor.measurements.v1`.
  - `spark/sql/greenhouse_queries.sql` — Spark SQL queries for hourly metrics and alerts.
  - `spark/ml/train_model.py` — ML entry point delegating to batch training.

## Student 4 — Airflow, Dashboard and Orchestration
- **Branch:** `feature/student-4-airflow-dashboard`
- **Owned directories:** `airflow/`, `dashboard/` (integrating with `infrastructure/spark/api.py`)
- **Files:**
  - `airflow/dags/hourly_greenhouse_pipeline.py` — Hourly DAG (`@hourly`) triggering `POST http://pipeline-api:8000/run` and polling `/health`.
  - `airflow/dags/daily_greenhouse_analytics.py` — Daily DAG (`@daily`) reusing the pipeline trigger and verification tasks.
  - `dashboard/Dockerfile` — Streamlit `1.41.1` + Pandas + Boto3 container image.
  - `dashboard/app/app.py` — Dashboard reading Gold JSON exports (`data/gold/`) to display KPIs, per-greenhouse historical charts, threshold alerts, predictions, and irrigation guidance.

## Shared Infrastructure (All Students)
Maintained on `develop` and `main`: `docker-compose.yml`, `.env.example`, `.gitignore`, `Makefile`, `infrastructure/`, `scripts/`, `docs/`, `README.md`, `CONTRIBUTING.md`, `CHANGELOG.md`, `LICENSE`.
