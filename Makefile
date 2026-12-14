PYTHON ?= python

.PHONY: config up down logs health test lint format demo pipeline reset

config:
	docker compose config --quiet

up:
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

health:
	docker compose ps

test:
	$(PYTHON) -m pytest -q

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format:
	$(PYTHON) -m ruff format .

demo:
	$(PYTHON) -m ingestion.simulator.simulator --greenhouses 3 --events 12 --output data/demo/events.jsonl

pipeline:
	docker compose exec pipeline-api python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/health').read().decode())"

reset:
	docker compose down --volumes --remove-orphans
