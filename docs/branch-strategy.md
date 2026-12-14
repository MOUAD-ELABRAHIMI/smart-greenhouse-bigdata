# Git Branching Strategy

This repository follows a domain-oriented Git workflow built around the four core modules of the Smart Greenhouse Big Data platform.

## Branches

| Branch | Purpose | Protection / Merge Policy |
|---|---|---|
| `main` | Stable, integrated release branch | Receives tested merges from `develop` via PR |
| `develop` | Integration branch combining all modules | Receives reviewed PRs from `feat/*`, `fix/*`, `docs/*`, `chore/*` branches |
| `feat/ingestion` | Sensor simulator, schemas, Kafka, Bronze ingestion | Merges into `develop` via PR |
| `feat/lakehouse` | MinIO bucket setup, Hudi COW/MOR configs & inspection | Merges into `develop` via PR |
| `feat/spark-ml` | Spark batch/streaming ETL, SQL, MLlib forecasting | Merges into `develop` via PR |
| `feat/airflow-dashboard` | Airflow DAGs, orchestration, and visualization | Merges into `develop` via PR |

## Integration Flow

```mermaid
gitGraph
  commit id: "shared foundation"
  branch develop
  checkout develop
  branch feat/ingestion
  commit id: "simulator and schema"
  commit id: "kafka producer and bronze"
  checkout develop
  merge feat/ingestion
  branch feat/lakehouse
  commit id: "minio and hudi config"
  checkout develop
  merge feat/lakehouse
  branch feat/spark-ml
  commit id: "spark etl and ml"
  checkout develop
  merge feat/spark-ml
  branch feat/airflow-dashboard
  commit id: "airflow dags and ui"
  checkout develop
  merge feat/airflow-dashboard
  checkout main
  merge develop
```

## Rules

1. **Shared infrastructure stays consistent:** `docker-compose.yml`, `.env.example`, `.gitignore`, `Makefile`, `config/`, `infrastructure/`, `scripts/`, and `docs/` live in `develop` and `main`.
2. **Feature branches stay scoped:** Each feature branch focuses on a clear module or milestone change.
3. **Conventional Commits:** Every commit uses `type(scope): description` (`feat(ingestion): ...`, `feat(lakehouse): ...`, `feat(spark): ...`, `feat(ml): ...`, `feat(airflow): ...`, `fix(...): ...`, `docs(...): ...`).
4. **Never commit secrets or generated data:** `.env`, `data/` outputs (except `data/demo/.gitkeep`), and `airflow/logs/` are excluded by `.gitignore`.
