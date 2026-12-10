# Test Report

Status recorded strictly from checks actually executed in this repository.

## Status Matrix

| Component | Designed | Implemented | Tested | Integrated | Completed | Evidence or Limitation |
|---|---|---|---|---|---|---|
| Sensor simulator | Yes | Yes | Yes | Yes | Yes | `pytest ingestion/tests` passed; 240 events generated and delivered to Kafka. |
| Event validation | Yes | Yes | Yes | Yes | Yes | Unit tests (`test_event_contract.py`) passed (`4 passed`). |
| Kafka producer | Yes | Yes | Yes | Yes | Yes | Published 60 cycles / 240 events to `kafka:9092` in Docker Compose. |
| Bronze consumer / MinIO | Yes | Yes | Yes | Yes | Yes | Persisted Bronze `.jsonl` objects in MinIO (`481` keys under `bronze/`). |
| Hudi Silver/Gold writer | Yes | Yes | Yes | Yes | Partial | `process_batch.py` succeeded (`status=success`), creating Silver & Gold COW Hudi tables; `mor_demo.py` and `inspect_tables.py` not run separately. |
| Spark SQL and transformations | Yes | Yes | Yes | Yes | Partial | Batch ETL (`process_batch.py`) ran end-to-end; standalone `greenhouse_queries.sql` not executed separately. |
| Structured Streaming | Yes | Yes | Syntax only | No | No | `bronze_stream.py` compiles; streaming runtime not executed separately. |
| Spark MLlib model | Yes | Yes | Yes | Yes | Partial | `RandomForestRegressor` trained in `process_batch.py` and exported `data/gold/predictions` and `data/gold/model_metrics`; metric values not separately inspected. |
| Airflow hourly/daily DAGs | Yes | Yes | Syntax only | No | No | DAG files present and Airflow containers configured; live DAG trigger in Airflow UI not separately verified. |
| Streamlit dashboard | Yes | Yes | Syntax only | Partial | No | Gold JSON exports generated at `data/gold/`; live browser rendering at `:8501` not separately verified. |
| Docker Compose | Yes | Yes | Yes | Yes | Yes | `docker compose config --quiet` passed (`ExitCode=0`); containers built and ran `demo.ps1` pipeline. |

## Checks Executed

1. `docker compose config --quiet` — passed (`ExitCode=0`).
2. `python -m pytest ingestion/tests -q` — `4 passed in 0.02s` (`test_event_contract.py` + `test_simulator.py`).
3. `.\scripts\demo.ps1` + `POST http://localhost:8000/run` — completed with `status=success` in `2m21s` after adding `numpy` to `infrastructure/spark/Dockerfile`, syncing MinIO Bronze files in `spark/transformations/process_batch.py`, and fixing `ss_tot` parentheses.
4. Verified generated outputs under `data/bronze/`, `data/hudi/` (`silver_sensor_measurements`, `gold_greenhouse_hourly`, `gold_alerts`, `gold_soil_moisture_predictions`), and `data/gold/` (`alerts`, `greenhouse_hourly`, `model_metrics`, `predictions`).

## Remaining Manual Checks

- Open http://localhost:8501 while Docker Desktop is running to inspect live Streamlit charts, alerts, and predictions.
- Open http://localhost:8080 to trigger `hourly_greenhouse_pipeline` and inspect Airflow task logs.
- Optionally run `lakehouse/hudi/mor_demo.py`, `lakehouse/hudi/inspect_tables.py`, and `spark/streaming/bronze_stream.py`.
