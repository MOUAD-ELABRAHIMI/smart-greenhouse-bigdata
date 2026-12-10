# Architecture

The authoritative architecture is maintained in [`docs/blueprint.md`](blueprint.md), [`docs/interfaces.md`](interfaces.md), and the ten editable Mermaid diagrams under [`docs/diagrams/`](diagrams/). Diagrams must be updated in the same pull request as any architecture change.

## End-to-End Architecture

```mermaid
flowchart LR
  S["Python sensor simulators"] --> K["Kafka (sensor.measurements.v1)"]
  K --> B["Bronze JSONL in MinIO"]
  B --> P["Spark processing & MLlib"]
  P --> Si["Silver Hudi (COW)"]
  Si --> G["Gold Hudi & JSON exports"]
  A["Airflow DAGs"] --> API["Pipeline API (:8000)"]
  API --> P
  G --> D["Streamlit dashboard (:8501)"]
```

## Layers & Components

1. **Ingestion (`ingestion/`):** Simulates 3 greenhouses (`serre_01`–`serre_03`), validates sensor payloads against `ingestion/schemas/event.py`, publishes to Kafka (`kafka:9092`), and persists raw JSONL events into MinIO via `bronze_consumer.py`.
2. **Lakehouse (`lakehouse/`):** Initializes MinIO prefix markers (`bronze/`, `silver/`, `gold/`) and centralizes Apache Hudi `1.2.1` table options (`table_config.py`), plus `mor_demo.py` and `inspect_tables.py`.
3. **Spark Processing & ML (`spark/`):** Syncs Bronze JSONL from MinIO, deduplicates by `event_id`, writes `silver_sensor_measurements`, computes hourly averages (`gold_greenhouse_hourly`) and threshold alerts (`gold_alerts`), and trains a `RandomForestRegressor` (`gold_soil_moisture_predictions` + RMSE/MAE/R²).
4. **Orchestration & Dashboard (`airflow/`, `dashboard/`, `infrastructure/spark/api.py`):** Hourly and daily Airflow DAGs trigger Spark via `POST /run` and poll `/health`. Streamlit renders Gold JSON exports from `data/gold/`.
