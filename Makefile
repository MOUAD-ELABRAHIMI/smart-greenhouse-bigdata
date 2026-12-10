SHELL := /bin/sh

.PHONY: config up down logs health test demo pipeline reset
config:
	docker compose config
up:
	docker compose --profile dashboard up -d --build
down:
	docker compose down
logs:
	docker compose logs -f --tail=100
health:
	docker compose ps
test:
	python3 -m pytest -q
demo:
	python3 ingestion/simulator/simulator.py --greenhouses 3 --events 12 --output data/demo/events.jsonl
pipeline:
	docker compose exec pipeline-api python -c "import urllib.request; print(urllib.request.urlopen("http://localhost:8000/health").read().decode())"
reset:
	docker compose down --volumes --remove-orphans
