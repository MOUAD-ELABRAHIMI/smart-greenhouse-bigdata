# Git workflow

Work starts from `develop` or the assigned student feature branch (`feature/student-1-ingestion`, `feature/student-2-lakehouse`, `feature/student-3-spark-ml`, `feature/student-4-airflow-dashboard`).

1. Pull the latest `develop` before starting new work.
2. Commit changes on your assigned feature branch using Conventional Commit messages.
3. Push your feature branch and open a Pull Request into `develop`.
4. Reviewers verify tests, Docker Compose compatibility, and any `docs/interfaces.md` or diagram updates.
5. After integration verification, `develop` is merged into `main` and tagged using Semantic Versioning.

See [`docs/branch-strategy.md`](branch-strategy.md) and [`CONTRIBUTING.md`](../CONTRIBUTING.md) for full details.
