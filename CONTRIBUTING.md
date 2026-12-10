# Contributing to Smart Greenhouse Big Data

## Branching Workflow

1. **Do not push directly to `main`.**
2. Work on your assigned feature branch:
   - Student 1 (Ingestion & Kafka): `feature/student-1-ingestion`
   - Student 2 (Lakehouse & Hudi): `feature/student-2-lakehouse`
   - Student 3 (Spark & MLlib): `feature/student-3-spark-ml`
   - Student 4 (Airflow & Dashboard): `feature/student-4-airflow-dashboard`
3. Before starting new work, sync with `develop`:
   ```powershell
   git fetch origin
   git checkout <your-feature-branch>
   git merge origin/develop
   ```
4. Open a Pull Request from your feature branch into `develop` using [`.github/PULL_REQUEST_TEMPLATE/pull_request_template.md`](.github/PULL_REQUEST_TEMPLATE/pull_request_template.md).
5. Shared contracts (`docs/interfaces.md`), `docker-compose.yml`, and architecture diagrams (`docs/diagrams/`) must be updated in the same Pull Request whenever an interface changes.

## Commit Conventions

Use [Conventional Commits](https://www.conventionalcommits.org/):

- `feat(ingestion): ...`
- `feat(kafka): ...`
- `feat(lakehouse): ...`
- `feat(hudi): ...`
- `feat(spark): ...`
- `feat(ml): ...`
- `feat(airflow): ...`
- `feat(dashboard): ...`
- `fix(...): ...`
- `docs: ...`
- `test: ...`
- `chore: ...`

## Pre-PR Checklist

- Ensure `.env` and generated `data/` or `logs/` files are **not** staged (`git status`).
- Validate Compose if modified: `docker compose config --quiet`.
- Run relevant tests (`python -m pytest ingestion/tests -q`).
- Record any newly executed checks honestly in `docs/test-report.md`.
