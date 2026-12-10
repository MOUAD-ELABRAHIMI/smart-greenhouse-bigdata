# Git Branching Strategy

This repository follows a structured 4-student Git flow designed around the four modules of the Smart Greenhouse Big Data platform.

## Branches

| Branch | Purpose | Protection / Merge Policy |
|---|---|---|
| `main` | Stable, integrated release branch | Receives tested merges from `develop` via PR |
| `develop` | Integration branch combining all 4 modules | Receives reviewed PRs from feature branches |
| `feature/student-1-ingestion` | Student 1 – Sensor simulator, schemas, Kafka, Bronze consumer | Merges into `develop` via PR |
| `feature/student-2-lakehouse` | Student 2 – MinIO bucket setup, Hudi COW/MOR configs & inspection | Merges into `develop` via PR |
| `feature/student-3-spark-ml` | Student 3 – Spark batch/streaming ETL, SQL, MLlib Random Forest | Merges into `develop` via PR |
| `feature/student-4-airflow-dashboard` | Student 4 – Airflow hourly/daily DAGs & Streamlit dashboard | Merges into `develop` via PR |

## Integration Flow

```mermaid
gitGraph
  commit id: "chore: shared foundation"
  branch develop
  checkout develop
  branch feature/student-1-ingestion
  commit id: "feat(ingestion): simulator & schema"
  commit id: "feat(kafka): producer & bronze consumer"
  checkout develop
  merge feature/student-1-ingestion
  branch feature/student-2-lakehouse
  commit id: "feat(lakehouse): minio & hudi config"
  checkout develop
  merge feature/student-2-lakehouse
  branch feature/student-3-spark-ml
  commit id: "feat(spark): batch, streaming & ml"
  checkout develop
  merge feature/student-3-spark-ml
  branch feature/student-4-airflow-dashboard
  commit id: "feat(airflow): dags & streamlit dashboard"
  checkout develop
  merge feature/student-4-airflow-dashboard
  checkout main
  merge develop
```

## Rules

1. **Shared infrastructure stays consistent:** `docker-compose.yml`, `.env.example`, `.gitignore`, `Makefile`, `infrastructure/`, `scripts/`, and `docs/` live in the shared base, `develop`, and `main`.
2. **Feature branches stay scoped:** Each feature branch adds and evolves only its module's files (plus compatible shared changes via PR if needed).
3. **Conventional Commits:** Every commit uses `type(scope): description` (`feat(ingestion): ...`, `feat(lakehouse): ...`, `feat(spark): ...`, `feat(ml): ...`, `feat(airflow): ...`, `feat(dashboard): ...`).
4. **Never commit secrets or generated data:** `.env`, `data/` outputs (except `data/demo/.gitkeep`), and `airflow/logs/` are excluded by `.gitignore`.
