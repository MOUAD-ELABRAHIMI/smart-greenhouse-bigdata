$ErrorActionPreference = "Continue"
Write-Host "Container status"
docker compose ps
Write-Host "Pipeline API"
try { Invoke-RestMethod http://localhost:8000/health | ConvertTo-Json } catch { Write-Host "Pipeline API unavailable" }
Write-Host "Kafka port"; Test-NetConnection localhost -Port 9092 -InformationLevel Quiet
Write-Host "MinIO API port"; Test-NetConnection localhost -Port 9000 -InformationLevel Quiet
Write-Host "Airflow port"; Test-NetConnection localhost -Port 8080 -InformationLevel Quiet
Write-Host "Dashboard port"; Test-NetConnection localhost -Port 8501 -InformationLevel Quiet
