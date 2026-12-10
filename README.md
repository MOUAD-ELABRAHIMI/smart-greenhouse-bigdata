# Smart Greenhouse – Intelligent Agricultural Greenhouse Monitoring and Prediction using Big Data

An end-to-end, containerized Big Data lakehouse platform for simulating multi-greenhouse IoT telemetry, ingesting events through Apache Kafka, persisting Bronze/Silver/Gold layers with MinIO and Apache Hudi, detecting environmental anomalies and forecasting soil moisture with Apache Spark MLlib, orchestrating workflows with Apache Airflow, and visualizing metrics in Streamlit.

---

## Objectives

1. Simulate realistic telemetry across multiple greenhouses (`serre_01`–`serre_03`) covering temperature, air humidity, soil moisture, and light intensity—including abnormal conditions.
2. Enforce a shared event schema contract (`docs/interfaces.md`) across streaming ingestion, storage, processing, and visualization.
3. Implement a Medallion Lakehouse architecture (Bronze JSONL in MinIO, Silver and Gold Apache Hudi tables).
4. Detect threshold anomalies (e.g., low soil moisture `< 20%`, high temperature `> 35 °C`, high air humidity `> 90%`) and train an MLlib `RandomForestRegressor` for soil-moisture prediction evaluated with RMSE, MAE, and R².
5. Schedule automated hourly and daily pipelines in Apache Airflow and surface Gold-layer analytics in a Streamlit dashboard.
6. Organize collaborative development cleanly across four student feature branches integrated through `develop` into `main`.

---

## Main Features

- **IoT Sensor Simulator & Schema Validation:** Deterministic-friendly generator (`ingestion/simulator/simulator.py`) and strict event validator (`ingestion/schemas/event.py`).
- **Reliable Kafka Ingestion:** Producer with validation and exponential-backoff retries (`ingestion/producers/kafka_producer.py`) publishing to `sensor.measurements.v1` partitioned by `greenhouse_id`.
- **Medallion Lakehouse (MinIO + Apache Hudi):**
  - **Bronze:** Raw JSONL events archived in MinIO (`bronze/sensor_measurements/...`) via `ingestion/producers/bronze_consumer.py` and bucket bootstrap (`lakehouse/bronze/init_bucket.py`).
  - **Silver & Gold:** Apache Hudi 1.2.1 Copy-on-Write tables (`silver_sensor_measurements`, `gold_greenhouse_hourly`, `gold_alerts`, `gold_soil_moisture_predictions`) plus a separate Merge-on-Read comparison demo (`lakehouse/hudi/mor_demo.py`).
- **Spark Processing & MLlib:** Batch ETL (`spark/transformations/process_batch.py`), Structured Streaming job (`spark/streaming/bronze_stream.py`), Spark SQL queries (`spark/sql/greenhouse_queries.sql`), and Random Forest regression (`spark/ml/train_model.py`).
- **Airflow Orchestration & Pipeline API:** Hourly (`hourly_greenhouse_pipeline`) and daily (`daily_greenhouse_analytics`) DAGs calling the FastAPI trigger service (`infrastructure/spark/api.py`).
- **Streamlit Dashboard:** Live Gold-layer KPIs, per-greenhouse historical charts, threshold alerts, and soil-moisture predictions with irrigation guidance (`dashboard/app/app.py`).

---

## Architecture Diagram

```mermaid
flowchart LR
  S["Python Sensor Simulator<br/>(ingestion/simulator)"] --> K["Apache Kafka 4.1.2<br/>topic: sensor.measurements.v1"]
  K --> BC["Bronze Consumer<br/>(bronze_consumer.py)"]
  BC --> M["MinIO / S3 Storage<br/>Bronze JSONL"]
  M --> SP["Apache Spark 3.5.7<br/>(process_batch.py)"]
  K -. "Structured Streaming<br/>(bronze_stream.py)" .-> SP
  SP --> SI["Silver Hudi Table<br/>silver_sensor_measurements"]
  SI --> G["Gold Hudi Tables & JSON Exports<br/>hourly, alerts, predictions, metrics"]
  AF["Apache Airflow 3.4.0<br/>Hourly & Daily DAGs"] --> API["FastAPI Pipeline API<br/>(:8000 /run, /health)"]
  API --> SP
  G --> D["Streamlit Dashboard<br/>(:8501)"]
```

Additional editable Mermaid diagrams are maintained under [`docs/diagrams/`](docs/diagrams/).

---

## Technologies Used

| Layer | Technology | Version / Image |
|---|---|---|
| Message Broker | Apache Kafka (KRaft) | `apache/kafka:4.1.2` |
| Object Storage | S3-compatible MinIO / Silo | `docker.io/pgsty/silo:RELEASE.2026-12-07T07-00-00Z` |
| Lakehouse Format | Apache Hudi (COW & MOR) | `org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.1` |
| Processing & ML | Apache Spark / PySpark / MLlib | `pyspark==3.5.7` (Python 3.11, Java 17) |
| Orchestration | Apache Airflow + PostgreSQL | `apache/airflow:3.4.0`, `postgres:16.4` |
| Pipeline Trigger API | FastAPI + Uvicorn | `fastapi==0.115.6`, `uvicorn==0.34.0` |
| Visualization | Streamlit + Pandas | `streamlit==1.41.1`, `pandas==2.2.3` |
| Container Runtime | Docker Desktop / Compose | Docker Compose v2.14+ |

---

## Data Pipeline Flow

1. **Simulate & Validate:** `simulator.py` generates readings for 3 greenhouses (`serre_01`–`serre_03`) across 4 sensor types (`temperature`, `air_humidity`, `soil_moisture`, `light_intensity`), including a `low_soil_moisture` (`8.0%`) anomaly. `validate_event()` verifies required fields, units, numeric values, and ISO-8601 UTC timestamps.
2. **Publish to Kafka:** `kafka_producer.py` sends validated JSON payloads to topic `sensor.measurements.v1` using `greenhouse_id` as the partition key.
3. **Bronze Persistence:** `bronze_consumer.py` consumes from Kafka (`smart-greenhouse-bronze-v1`), appends `ingested_at`, and stores raw JSONL objects in MinIO under `bronze/sensor_measurements/event_date=YYYY-MM-DD/`.
4. **Spark & Hudi Processing:** Triggered via `POST http://localhost:8000/run` (manually or via Airflow), `process_batch.py` syncs Bronze JSONL files from MinIO, deduplicates by `event_id`, writes `silver_sensor_measurements` (Hudi COW), aggregates hourly metrics (`gold_greenhouse_hourly`), flags threshold anomalies (`gold_alerts`), trains a 30-tree `RandomForestRegressor` to predict next soil-moisture readings (`gold_soil_moisture_predictions`), and exports JSON views (`rmse`, `mae`, `r2`, alerts, hourly metrics, predictions) to `data/gold/`.
5. **Visualization:** Streamlit reads `data/gold/` exports and displays current KPIs, per-greenhouse trends, alerts, and irrigation recommendations (without hardcoded values).

---

## Four-Student Division of Responsibilities

| Student | Branch | Owned Directories | Scope |
|---|---|---|---|
| **Student 1** | `feature/student-1-ingestion` | `ingestion/` | Sensor simulator, event schema & contract validation, Kafka producer, Bronze consumer, ingestion unit tests |
| **Student 2** | `feature/student-2-lakehouse` | `lakehouse/` | MinIO bucket initialization, Bronze layout, Hudi table options (`COW`), `mor_demo.py` (`MOR`), Hudi inspection script |
| **Student 3** | `feature/student-3-spark-ml` | `spark/` | Spark configuration, batch ETL, Structured Streaming job, Spark SQL queries, anomaly alerts, MLlib Random Forest & metrics |
| **Student 4** | `feature/student-4-airflow-dashboard` | `airflow/`, `dashboard/` | Hourly/daily Airflow DAGs, retries & health polling against `pipeline-api`, Streamlit Gold dashboard |

Shared infrastructure (`docker-compose.yml`, `.env.example`, `.gitignore`, `Makefile`, `infrastructure/`, `scripts/`, `docs/`, `README.md`, `CONTRIBUTING.md`) is maintained on `develop` and `main`. See [`docs/student-responsibilities.md`](docs/student-responsibilities.md).

---

## Branch Strategy

- `main` – Stable, reviewed, integrated project ready for demonstration.
- `develop` – Integration branch combining all four modules.
- `feature/student-1-ingestion` – Student 1 module development.
- `feature/student-2-lakehouse` – Student 2 module development.
- `feature/student-3-spark-ml` – Student 3 module development.
- `feature/student-4-airflow-dashboard` – Student 4 module development.

See [`docs/branch-strategy.md`](docs/branch-strategy.md) and [`CONTRIBUTING.md`](CONTRIBUTING.md) for the Pull Request workflow and Conventional Commit conventions.

---

## Project Directory Structure

```text
smart-greenhouse-bigdata/
├── .env.example                 # Environment template (copy to .env locally)
├── .gitignore                   # Excludes .env, generated data/, logs/, caches
├── .github/                     # Issue and Pull Request templates
├── CHANGELOG.md
├── CONTRIBUTING.md
├── LICENSE
├── Makefile
├── README.md
├── docker-compose.yml           # Kafka, MinIO, Postgres, Airflow, Spark API, Dashboard
├── airflow/
│   ├── dags/                    # hourly_greenhouse_pipeline.py, daily_greenhouse_analytics.py
│   └── plugins/
├── dashboard/
│   ├── Dockerfile
│   ├── app/app.py               # Streamlit Gold-layer dashboard
│   ├── assets/
│   └── tests/
├── docs/
│   ├── architecture.md
│   ├── blueprint.md
│   ├── branch-strategy.md
│   ├── data-dictionary.md
│   ├── diagrams/                # 10 Mermaid architecture & workflow diagrams
│   ├── final-delivery-status.md
│   ├── git-workflow.md
│   ├── interfaces.md            # Shared Kafka/Hudi/Dashboard contract
│   ├── setup-windows.md
│   ├── student-guides/          # Oral defense guides (FR)
│   ├── student-responsibilities.md
│   └── test-report.md
├── infrastructure/
│   └── spark/                   # Dockerfile & FastAPI trigger service (api.py)
├── ingestion/
│   ├── producers/               # kafka_producer.py, bronze_consumer.py
│   ├── schemas/                 # event.py contract validator
│   ├── simulator/               # simulator.py
│   └── tests/                   # test_event_contract.py, test_simulator.py
├── lakehouse/
│   ├── bronze/                  # init_bucket.py
│   └── hudi/                    # table_config.py, mor_demo.py, inspect_tables.py
├── scripts/
│   ├── demo.ps1                 # End-to-end Windows PowerShell demo script
│   └── health_check.ps1         # Container and port check script
└── spark/
    ├── config/                  # spark-defaults.conf
    ├── ml/                      # train_model.py
    ├── sql/                     # greenhouse_queries.sql
    ├── streaming/               # bronze_stream.py
    └── transformations/         # process_batch.py
```

---

## Installation Prerequisites

- **OS:** Windows 10 or Windows 11 (WSL 2 backend enabled)
- **Docker Desktop:** Docker Engine + Docker Compose v2.14+ with at least **8 GB RAM** and **15 GB free disk space**
- **Git for Windows**
- **Python 3.9+** (optional for running host-side unit tests; container workloads run in Python 3.11)

---

## Windows PowerShell Setup & Docker Compose Launch

1. **Create `.env` from the template:**
   ```powershell
   Copy-Item .env.example .env
   ```
   Review `.env` and customize credentials if needed (do not commit `.env`).

2. **Validate the Compose file:**
   ```powershell
   docker compose config
   ```

3. **Run the automated end-to-end demo (recommended):**
   ```powershell
   .\scripts\demo.ps1
   ```
   This starts all services (`--profile dashboard`), initializes the MinIO bucket, produces 60 sensor cycles (240 messages) to Kafka, persists them into Bronze, triggers Spark/Hudi batch processing, and exports Gold views.

4. **Or start services manually:**
   ```powershell
   docker compose up -d --build
   .\scripts\health_check.ps1
   ```

See [`docs/setup-windows.md`](docs/setup-windows.md) for detailed manual steps, troubleshooting, and volume reset commands.

---

## Running the Simulator

- **Generate a local JSONL sample (host or container):**
  ```powershell
  python ingestion/simulator/simulator.py --greenhouses 3 --events 12 --output data/demo/events.jsonl
  ```
- **Publish 60 cycles (240 events) directly to Kafka inside Docker:**
  ```powershell
  docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/kafka_producer.py --events 60 --greenhouses 3 --bootstrap-servers kafka:9092
  ```

---

## Accessing Services (Verified Ports)

| Service | URL / Address | Default Credentials (`.env.example`) |
|---|---|---|
| **Streamlit Dashboard** | http://localhost:8501 | None |
| **Apache Airflow UI** | http://localhost:8080 | `airflow` / `airflow` |
| **Pipeline API** | http://localhost:8000 (`/health`, `POST /run`) | None |
| **MinIO Console** | http://localhost:9001 | `greenhouse` / `greenhouse-secret-change-me` |
| **MinIO S3 API** | http://localhost:9000 | `greenhouse` / `greenhouse-secret-change-me` |
| **Kafka Broker** | `localhost:9092` (host) / `kafka:9092` (Docker) | None |

---

## Running Tests

- **Run ingestion unit tests locally:**
  ```powershell
  python -m pytest ingestion/tests -q
  ```
  *(Note: Pass `ingestion/tests` explicitly on Windows so `pytest` does not traverse the Linux symlink inside `airflow/logs/` created by Airflow in Docker.)*
- **Run syntax compilation across all Python modules:**
  ```powershell
  python -m compileall -q ingestion lakehouse spark airflow dashboard infrastructure
  ```
- **Check platform health:**
  ```powershell
  .\scripts\health_check.ps1
  ```

---

## Known Limitations & Unverified Components

- **Single-node local setup:** Kafka KRaft, Spark local mode, Airflow `LocalExecutor`, and MinIO run as single-node containers for academic demonstration, not high-availability production clusters.
- **Simulated data:** Sensor readings are generated synthetically (`simulator.py`), not streamed from physical ESP32 hardware.
- **Verification status (see [`docs/test-report.md`](docs/test-report.md)):**
  - Verified: `docker compose config`, `ingestion/tests` (`4 passed`), `pipeline-api` Spark/Hudi batch execution (`status=success` generating `data/bronze`, `data/hudi`, and `data/gold` JSON exports).
  - Not separately executed/verified here: live Streamlit UI browser inspection, manual Airflow UI DAG run inspection, `lakehouse/hudi/mor_demo.py`, `lakehouse/hudi/inspect_tables.py`, and `spark/streaming/bronze_stream.py`.
