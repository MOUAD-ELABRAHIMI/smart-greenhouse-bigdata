# Smart Greenhouse — Big Data Platform

Containerized Big Data & Lakehouse platform for real-time greenhouse telemetry, anomaly alerting, and soil-moisture forecasting.

---

## Full Application Architecture

```mermaid
flowchart LR
  subgraph INGEST["1. Ingestion (feat/ingestion)"]
    SIM["Physics Simulator / ESP32"] -->|MQTT QoS 1| MQTT["Mosquitto (:1883)"]
    MQTT --> GW["MQTT-Kafka Gateway"]
    GW -->|Valid| K1["Kafka: mesures_serre"]
    GW -->|Invalid| DLQ["Kafka: mesures_serre_dlq"]
  end

  subgraph LAKE["2. Lakehouse (feat/lakehouse)"]
    K1 --> BW["Bronze Micro-Batch Writer"]
    BW --> MINIO["MinIO S3 (:9001)"]
    MINIO --> SILVER["Silver: Hudi MoR"]
  end

  subgraph PROC["3. Spark & ML (feat/spark-ml)"]
    K1 --> SS["Spark Structured Streaming"]
    SS -->|YAML Rules| ALERTS["Gold: gold_alerts"]
    SILVER --> BATCH["Spark Batch + RandomForest"]
    BATCH --> GOLD["Gold: Hourly, Predictions, Metrics"]
  end

  subgraph ORCH["4. Orchestration & UI (feat/airflow-dashboard)"]
    AF["Airflow DAGs (:8080)"] -->|POST /run| API["FastAPI Pipeline API (:8000)"]
    API --> BATCH
    GOLD --> UI["Streamlit Dashboard (:8501)"]
    ALERTS --> UI
  end
```

---

## Tech Stack

| Layer | Technology | Port / Interface |
|---|---|---|
| **MQTT Broker** | Eclipse Mosquitto `2.0.20` | `localhost:1883` |
| **Streaming** | Apache Kafka `4.1.2` (KRaft) | `localhost:9092` |
| **Object Storage** | MinIO / Silo S3 | API `:9000` · Console `:9001` |
| **Lakehouse** | Apache Hudi `1.2.1` (MoR & CoW) | `data/hudi/` |
| **Processing & ML** | Apache Spark `3.5.7` (PySpark + MLlib) | `spark-streaming` · `pipeline-api` |
| **Orchestration** | Apache Airflow `3.4.0` + PostgreSQL `16.4` | `http://localhost:8080` |
| **Pipeline API** | FastAPI + Uvicorn | `http://localhost:8000/docs` |
| **Dashboard** | Streamlit `1.41.1` + Pandas | `http://localhost:8501` |

---

## Git Branch Strategy

```mermaid
gitGraph
  commit id: "v0.1.0 foundation"
  branch develop
  checkout develop
  branch feat/ingestion
  commit id: "MQTT + Kafka gateway"
  checkout develop
  merge feat/ingestion
  branch feat/lakehouse
  commit id: "Bronze + Hudi MoR"
  checkout develop
  merge feat/lakehouse
  branch feat/spark-ml
  commit id: "Streaming alerts + ML"
  checkout develop
  merge feat/spark-ml
  branch feat/airflow-dashboard
  commit id: "Airflow + Dashboard"
  checkout develop
  merge feat/airflow-dashboard
  checkout main
  merge develop tag: "v1.0.0"
```

---

## Module Breakdown (Per Branch)

### 1. `feat/ingestion` — Sensor Simulation, MQTT & Kafka
**Owns:** `ingestion/` · `infrastructure/mosquitto/` · `docs/wokwi-esp32.md`

```mermaid
flowchart LR
  S["GreenhouseSimulator<br/>3 crops · diurnal cycles · anomalies"] -->|serres/id/capteurs/type| M["Mosquitto :1883"]
  M --> G["MqttKafkaGateway<br/>validate_event()"]
  G -->|acks=all · key=greenhouse_id| K["mesures_serre (3 partitions)"]
  G -->|bad JSON / unit / topic| D["mesures_serre_dlq"]
```

- **Physics simulator:** Day/night temperature & light, inverse humidity, soil evaporation + irrigation recovery, seeded noise, and 4 injectable anomalies (`heat_spike`, `rapid_drying`, `humidity_saturation`, `sensor_dropout`).
- **Contract & DLQ:** Strict schema validation (`ingestion/schemas/event.py`) isolates invalid messages without crashing downstream consumers.

---

### 2. `feat/lakehouse` — Bronze Micro-Batching & Hudi MoR
**Owns:** `lakehouse/` · `docs/adr/0002-hudi-mor-vs-cow-and-compaction.md`

```mermaid
flowchart LR
  K["Kafka: mesures_serre"] --> BW["bronze_writer.py<br/>100-msg / 10s micro-batches"]
  BW -->|event_date=YYYY-MM-DD| B["MinIO Bronze JSONL<br/>+ Kafka metadata"]
  B --> S["Silver: Hudi MERGE_ON_READ<br/>key=measurement_key · inline compaction (5)"]
  S --> G["Gold: Hudi COPY_ON_WRITE"]
```

- **No small files:** Buffers messages before flushing to MinIO, committing Kafka offsets only after S3 write succeeds.
- **Hudi MoR Silver:** Fast delta-log upserts deduplicated by `greenhouse_id|sensor_id|timestamp` with inline compaction every 5 commits.

---

### 3. `feat/spark-ml` — Structured Streaming Alerts & MLlib
**Owns:** `spark/` · `config/alert_rules.yml`

```mermaid
flowchart LR
  K["Kafka: mesures_serre"] --> SS["bronze_stream.py<br/>2m watermark · 3 checkpoints"]
  SS -->|Malformed| DLQ["data/dlq/streaming_malformed"]
  SS -->|YAML Rules| AL["gold_alerts (CRITICAL / WARNING)"]
  SS --> SI["Silver Hudi MoR"]
  SI --> BT["process_batch.py<br/>Hourly Agg + RandomForestRegressor"]
  BT --> MET["Predictions + RMSE / MAE / R2"]
```

- **Real-time alerts:** Evaluates `SOIL_MOISTURE_LOW`, `TEMP_HIGH`, `TEMP_LOW`, `HUMIDITY_HIGH`, and `SENSOR_SILENCE` on raw readings within seconds.
- **MLlib forecasting:** Trains a `RandomForestRegressor` on sensor features and exports predictions and metrics to `data/gold/`.

---

### 4. `feat/airflow-dashboard` — Orchestration & Visualization
**Owns:** `airflow/` · `dashboard/`

```mermaid
flowchart LR
  H["hourly_greenhouse_pipeline (@hourly)"] --> API["pipeline-api (:8000)"]
  D["daily_greenhouse_analytics (@daily)"] --> API
  API --> SP["Spark Batch Job"]
  SP --> G["data/gold/*.json"]
  G --> ST["Streamlit Dashboard (:8501)<br/>KPIs · Charts · Alerts · Irrigation"]
```

- **Airflow DAGs:** Trigger `POST /run` and poll `/health` with retries.
- **Streamlit UI:** Displays live greenhouse KPIs, historical charts, active alerts, and soil-moisture predictions.

---

## Quick Start (Windows PowerShell)

```powershell
Copy-Item .env.example .env -Force
docker compose --profile ingestion --profile streaming up -d --build
docker compose ps
```

### Run Tests & Linter

```powershell
python -m ruff check .
python -m pytest -q
```

### Service Access

| Service | URL | Credentials |
|---|---|---|
| **Streamlit Dashboard** | http://localhost:8501 | — |
| **MinIO Console** | http://localhost:9001 | `greenhouse` / `greenhouse-secret-change-me` |
| **Pipeline API (Swagger)** | http://localhost:8000/docs | — |
| **Airflow UI** | http://localhost:8080 | `airflow` / `airflow` |
