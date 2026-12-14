# Changelog

All notable changes to this project are documented in this file using Semantic Versioning.

## [0.2.0] - 2026-12-14

### Added
- Central runtime configuration and logging in `config/settings.py`.
- Linting, formatting, pre-commit, EditorConfig, and pytest configuration (`pyproject.toml`, `.pre-commit-config.yaml`, `.editorconfig`).
- Cross-platform `Makefile` targets (`config`, `up`, `down`, `logs`, `health`, `test`, `lint`, `format`, `demo`, `pipeline`, `reset`).
- Workspace skills installed under `.agents/skills/`.

### Changed
- Normalized repository line endings to LF via `.gitattributes`.
- Refactored `ingestion/`, `lakehouse/`, `spark/`, `airflow/`, `dashboard/`, and `infrastructure/spark/api.py` with explicit imports, type hints, docstrings, and structured logging.
- Renamed feature branches to domain-oriented names (`feat/ingestion`, `feat/lakehouse`, `feat/spark-ml`, `feat/airflow-dashboard`).
- Consolidated tests into `tests/` and removed empty placeholder folders.

## [0.1.0] - 2026-12-10

### Added
- Shared Docker Compose baseline (Kafka KRaft, MinIO, Postgres, Airflow, Spark API, Dashboard).
- Shared event schema contract, simulator, Kafka producer, Bronze consumer, Hudi table configs, Spark batch/MLlib job, and Airflow DAGs.
- Architecture diagrams under `docs/diagrams/` and setup documentation.
