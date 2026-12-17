# Git workflow

Work starts from `develop` using domain-based feature branches (`feat/ingestion`, `feat/lakehouse`, `feat/spark-ml`, `feat/airflow-dashboard`, or task-specific `feat/...`, `fix/...`, `docs/...`, `chore/...` branches).

1. Pull the latest `develop` before starting new work.
2. Commit changes on your assigned feature branch using Conventional Commit messages.
3. Push your feature branch and open a Pull Request into `develop`.
4. Reviewers verify tests, Docker Compose compatibility, and any `docs/interfaces.md` or diagram updates.
5. After integration verification, `develop` is merged into `main` and tagged using Semantic Versioning.

See [`docs/branch-strategy.md`](branch-strategy.md) and [`CONTRIBUTING.md`](../CONTRIBUTING.md) for full details.
