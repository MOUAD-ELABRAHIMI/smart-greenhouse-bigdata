# Windows launch guide

## Prerequisites

Use Windows 10 or 11 with Docker Desktop using the WSL 2 backend, Git for Windows, and at least 8 GB RAM available to Docker Desktop. Reserve at least 15 GB of free disk space for images, volumes, and generated data. Python is optional because the demo runs the simulator inside the project container.

Install Docker Desktop from Docker's official website and start it. Install Git for Windows, then open PowerShell.

## First launch

```powershell
git clone <repository-url>
cd smart-greenhouse-bigdata
Copy-Item .env.example .env
notepad .env
docker compose config
docker compose up -d --build
docker compose ps
```

Keep the credentials in `.env` private. The default local URLs use the values in the committed Compose file: Kafka `localhost:9092`, MinIO API `http://localhost:9000`, MinIO Console `http://localhost:9001`, Airflow `http://localhost:8080`, pipeline API `http://localhost:8000`, and dashboard `http://localhost:8501`. Airflow uses the username and password from `.env`; the default is `airflow` / `airflow`. MinIO uses `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `.env`.

## Run the demonstration

```powershell
.\scripts\demo.ps1
```

The script starts services, initializes the bucket, publishes 60 measurements for three greenhouses to Kafka, persists them to Bronze, triggers Spark, writes Silver and Gold Hudi tables, exports Gold views for the dashboard, and prints the URLs. The demo includes a low-soil-moisture event.

To inspect the platform separately:

```powershell
.\scripts\health_check.ps1
docker compose logs -f pipeline-api
docker compose logs -f airflow
```

Open the dashboard after the pipeline reports success. The dashboard reads generated Gold exports under `data/gold`; it does not contain hardcoded measurements.

## Manual pipeline commands

```powershell
docker compose exec pipeline-api python -c "import runpy; runpy.run_path('/opt/smart-greenhouse/lakehouse/bronze/init_bucket.py')"
docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/kafka_producer.py --events 60 --greenhouses 3 --bootstrap-servers kafka:9092
docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/bronze_consumer.py --max-messages 240
Invoke-RestMethod -Method Post -Uri http://localhost:8000/run
Invoke-RestMethod http://localhost:8000/health
```

The Kafka message count is four sensor events per simulation cycle. Bronze consumption therefore uses 240 messages for 60 cycles.

## Troubleshooting

If Docker fails to start, open Docker Desktop and check that the engine is running and has at least 8 GB RAM. If a port is busy, find the process with `Get-NetTCPConnection -LocalPort 8080` and stop it or change the host-side port in Compose.

For Kafka errors, run `docker compose logs kafka` and confirm the producer uses `kafka:9092` inside Compose. For MinIO errors, check `docker compose logs minio` and the three `MINIO_*` values. For Spark or Hudi errors, inspect `docker compose logs pipeline-api`; Hudi failures usually indicate a missing or incompatible Hudi bundle coordinate. For Airflow DAG failures, open the Airflow UI and inspect the task log. For dashboard errors, confirm that `data/gold` contains the Spark JSON exports and restart the dashboard profile.

## Shutdown and reset

```powershell
docker compose down
docker compose up -d
```

To delete all generated Kafka, MinIO, PostgreSQL, and local container volumes, use:

```powershell
docker compose down --volumes --remove-orphans
Remove-Item -Recurse -Force .\data\bronze, .\data\hudi, .\data\gold -ErrorAction SilentlyContinue
```

The reset command deletes stored measurements, Hudi tables, Airflow metadata, and dashboard exports.
