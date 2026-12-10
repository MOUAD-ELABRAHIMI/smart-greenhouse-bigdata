# Windows Setup Guide

For the original launch notes, see [`docs/WINDOWS_LAUNCH_GUIDE.md`](WINDOWS_LAUNCH_GUIDE.md).

## Prerequisites

- **Windows 10 or 11** with **Docker Desktop** (WSL 2 backend enabled)
- At least **8 GB RAM** allocated to Docker Desktop and **15 GB free disk space**
- **Git for Windows**
- **Python 3.9+** (optional for host-side `pytest`; containers bundle Python 3.11)

## 1. Clone and Configure

```powershell
git clone <repository-url>
cd smart-greenhouse-bigdata
Copy-Item .env.example .env
notepad .env
```

Keep `.env` local—it is excluded by `.gitignore`.

## 2. Validate and Launch Services

```powershell
docker compose config
docker compose up -d --build
docker compose ps
```

## 3. Run the Full Demo

```powershell
.\scripts\demo.ps1
```

`demo.ps1` checks Docker Desktop, validates Compose, starts all containers, initializes the MinIO bucket, sends 60 simulation cycles (240 sensor events) through Kafka, consumes them into Bronze, triggers Spark/Hudi via `POST http://localhost:8000/run`, and waits until `http://localhost:8000/health` returns `"success"`.

## 4. Check Health & Inspect Logs

```powershell
.\scripts\health_check.ps1
docker compose logs -f pipeline-api
docker compose logs -f airflow
```

## 5. Service Endpoints

- **Dashboard (Streamlit):** http://localhost:8501
- **Airflow UI:** http://localhost:8080 (`airflow` / `airflow`)
- **Pipeline API:** http://localhost:8000 (`/health`, `POST /run`)
- **MinIO Console:** http://localhost:9001 (`greenhouse` / `greenhouse-secret-change-me`)
- **MinIO API:** http://localhost:9000
- **Kafka:** `localhost:9092`

## 6. Stop or Reset

```powershell
# Stop containers (preserve data & volumes)
docker compose down

# Full reset (deletes volumes and generated Bronze/Hudi/Gold data)
docker compose down --volumes --remove-orphans
Remove-Item -Recurse -Force .\data\bronze, .\data\hudi, .\data\gold -ErrorAction SilentlyContinue
```
