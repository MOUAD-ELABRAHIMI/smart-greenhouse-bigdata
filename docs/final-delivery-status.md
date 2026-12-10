# Smart Greenhouse final delivery status

## What was built

The repository now contains an integrated implementation for sensor simulation, event validation, Kafka publishing, Bronze persistence to MinIO, Spark batch processing, Silver and Gold Hudi writers, Structured Streaming, Spark MLlib training, Airflow scheduling, a pipeline trigger API, and a Gold-backed Streamlit dashboard.

The implementation uses the shared event contract in `docs/interfaces.md`. The simulator generates three greenhouses, four sensor types, realistic UTC timestamps, unique event IDs, normal values, and a low-soil-moisture abnormal scenario. The Kafka producer validates events and retries failed sends. The Bronze consumer preserves original events in MinIO JSONL objects.

Spark validates and deduplicates Bronze records, writes Silver Hudi data, produces hourly Gold aggregates, creates configurable threshold alerts, and trains a RandomForestRegressor using historical simulated observations. The prediction target is the next observed soil-moisture value, with a 60-minute horizon field. RMSE, MAE, and R² are written only after Spark executes the model. A separate `lakehouse/hudi/mor_demo.py` demonstrates Merge-on-Read; the main tables use Copy-on-Write for simpler inspection.

Airflow has hourly and daily DAGs. The DAGs call the internal pipeline API, wait for the Spark job, retry failures, and fail when the API reports an error. The dashboard reads generated Gold exports from `data/gold`; it does not contain hardcoded measurement values.

## Modules and ownership

- Student 1: `ingestion/`, branch `feature/student-1-ingestion`.
- Student 2: `lakehouse/`, branch `feature/student-2-lakehouse`.
- Student 3: `spark/`, branch `feature/student-3-spark-ml`.
- Student 4: `airflow/`, `dashboard/`, and the pipeline trigger boundary, branch `feature/student-4-airflow-dashboard`.

The student branches exist, but no generated commit is attributed to a student. Students must make their own meaningful commits and pull requests using their own accounts.

## Checks passed in this environment

- Python compilation for ingestion, lakehouse, Spark, Airflow, dashboard, and infrastructure sources.
- Simulator and package producer run producing 240 events for three greenhouses.
- Shared event validation for all generated events.
- Abnormal low-soil-moisture scenario present in generated output.
- Source commits created with Conventional Commit messages.

## Checks not executable here

Docker is not installed in this sandbox, so Docker Compose parsing, image builds, Kafka delivery, MinIO writes, Spark/Hudi table creation, Structured Streaming, MLlib metrics, Airflow execution, dashboard rendering, and the end-to-end test were not run here. Pytest is also not installed. These are marked as unverified in `docs/test-report.md`; the project is not declared end-to-end complete until the Windows run is recorded there.

## Windows installation and launch

Open PowerShell in the repository and run:

```powershell
Copy-Item .env.example .env
notepad .env
docker compose config
docker compose up -d --build
docker compose ps
.\scripts\demo.ps1
```

The demo script checks Docker, starts services, initializes MinIO, publishes 60 simulation cycles through Kafka, consumes 240 sensor messages into Bronze, triggers Spark/Hudi, waits for the pipeline API, and prints the access URLs. It throws an error when Docker or the pipeline fails.

## Access URLs

- Dashboard: `http://localhost:8501`
- Airflow: `http://localhost:8080`
- Pipeline API health: `http://localhost:8000/health`
- MinIO API: `http://localhost:9000`
- MinIO Console: `http://localhost:9001`
- Kafka broker: `localhost:9092` for host-side tools; containers use `kafka:9092`.

Credentials are read from `.env`. The defaults are Airflow `airflow` / `airflow` and MinIO `greenhouse` / `greenhouse-secret-change-me`. Change them before sharing the project.

## Manual demonstration

```powershell
docker compose exec pipeline-api python -c "import runpy; runpy.run_path('/opt/smart-greenhouse/lakehouse/bronze/init_bucket.py')"
docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/kafka_producer.py --events 60 --greenhouses 3 --bootstrap-servers kafka:9092
docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/bronze_consumer.py --max-messages 240
Invoke-RestMethod -Method Post -Uri http://localhost:8000/run
Invoke-RestMethod http://localhost:8000/health
```

Open the dashboard after the health endpoint reports `success`. Open Airflow to inspect either DAG and task logs. Open MinIO to inspect the Bronze prefix and Hudi-related data volumes.

## Stop, restart, and reset

```powershell
docker compose down
docker compose up -d --build
docker compose down --volumes --remove-orphans
Remove-Item -Recurse -Force .\data\bronze, .\data\hudi, .\data\gold -ErrorAction SilentlyContinue
```

The reset command deletes Kafka, MinIO, PostgreSQL/Airflow metadata, Hudi output, and dashboard exports. The four oral-examination guides are in `docs/student-guides/`, the global questions are in `docs/student-guides/global-questions.md`, and the beginner launch instructions are in `docs/WINDOWS_LAUNCH_GUIDE.md`.
