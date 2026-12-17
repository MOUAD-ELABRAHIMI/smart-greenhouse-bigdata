$ErrorActionPreference = "Stop"

function Write-Section {
    param([string]$Title)
    Write-Host ""
    Write-Host "============================================================" -ForegroundColor Cyan
    Write-Host "  $Title" -ForegroundColor Cyan
    Write-Host "============================================================" -ForegroundColor Cyan
}

Clear-Host
Write-Section "SMART GREENHOUSE - INGESTION MODULE DEMO (feat/ingestion)"
Write-Host "Branch : $(git branch --show-current)"
Write-Host "Flow   : Simulator / ESP32 -> MQTT (Mosquitto) -> Gateway -> Kafka (mesures_serre + DLQ)"

Write-Section "1/6 Running Ingestion Unit Tests (22 tests)"
python -m pytest tests/test_event_contract.py tests/test_simulator.py tests/test_mqtt_gateway.py tests/test_kafka_producer.py -q
if ($LASTEXITCODE -ne 0) { throw "Ingestion unit tests failed." }

Write-Section "2/6 Checking Docker & Starting Ingestion Services"
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
}
docker version | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Docker Desktop is not running. Please start Docker Desktop first." }
docker compose --profile ingestion up -d mosquitto kafka mqtt-gateway simulator
docker compose ps mosquitto kafka mqtt-gateway simulator

Write-Section "3/6 MQTT-to-Kafka Gateway Logs"
docker compose logs --tail=10 mqtt-gateway

Write-Section "4/6 Sample Valid Events in Kafka (topic: mesures_serre, key: greenhouse_id)"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
    --bootstrap-server localhost:9092 `
    --topic mesures_serre `
    --from-beginning `
    --max-messages 4 `
    --property print.key=true `
    --timeout-ms 10000

Write-Section "5/6 Dead-Letter Queue Demo (invalid JSON -> mesures_serre_dlq)"
Write-Host "Publishing malformed payload '{bad-json' to serres/serre_01/capteurs/temperature..." -ForegroundColor Yellow
docker compose exec mosquitto mosquitto_pub -h localhost -p 1883 -t "serres/serre_01/capteurs/temperature" -m "{bad-json"
Start-Sleep -Seconds 2
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
    --bootstrap-server localhost:9092 `
    --topic mesures_serre_dlq `
    --from-beginning `
    --max-messages 1 `
    --property print.key=true `
    --timeout-ms 10000

Write-Section "6/6 Physics Simulator Anomaly Injection (heat_spike)"
docker compose run --rm --no-deps simulator python -m ingestion.simulator.simulator --greenhouses 1 --events 1 --interval 0 --anomaly heat_spike
Write-Host ""
Write-Host "Ingestion demo completed successfully." -ForegroundColor Green
