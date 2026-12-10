$ErrorActionPreference = "Stop"
Write-Host "[1/7] Checking Docker Desktop..."
docker version | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Docker Desktop is not available or the Docker engine is stopped." }
Write-Host "[2/7] Validating Compose configuration..."
docker compose config | Out-Null
Write-Host "[3/7] Starting services..."
docker compose --profile dashboard up -d --build
Write-Host "[4/7] Initializing the MinIO bucket..."
docker compose exec pipeline-api python -c "import runpy; runpy.run_path('/opt/smart-greenhouse/lakehouse/bronze/init_bucket.py')"
Write-Host "[5/7] Publishing 60 measurements through Kafka..."
docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/kafka_producer.py --events 60 --greenhouses 3 --bootstrap-servers kafka:9092
Write-Host "[6/7] Consuming Kafka into Bronze..."
docker compose run --rm --no-deps pipeline-api python /opt/smart-greenhouse/ingestion/producers/bronze_consumer.py --max-messages 240
Write-Host "[7/7] Triggering Spark/Hudi processing..."
Invoke-RestMethod -Method Post -Uri http://localhost:8000/run | Out-Host
Write-Host "Waiting for Spark job..."
for ($i=0; $i -lt 60; $i++) { $state = Invoke-RestMethod http://localhost:8000/health; if ($state.status -eq "success") { Write-Host "Pipeline completed."; break }; if ($state.status -eq "failed") { throw $state.error }; Start-Sleep -Seconds 10 }
Write-Host "Dashboard: http://localhost:8501"
Write-Host "Airflow:   http://localhost:8080"
Write-Host "MinIO:     http://localhost:9001"
