# Smart Greenhouse project blueprint

## 1. Architecture

The platform uses one event contract from sensor simulation to visualization. Python simulators publish validated JSON events to Kafka topic `sensor.measurements.v1`. A Bronze consumer persists the original event in MinIO as JSON Lines. Spark reads Bronze data, validates and deduplicates it, then writes Silver and Gold Hudi tables. Airflow schedules the batch and streaming jobs. Streamlit reads Gold outputs and exposes current indicators, historical charts, alerts, predictions, and irrigation recommendations.

The first implementation target is a single-node Docker Compose environment for Windows Docker Desktop. It demonstrates distributed-system interfaces without pretending that a single workstation is a production cluster.

## 2. Technology decisions

- **Kafka:** Apache Kafka `4.1.2` in KRaft mode, with one combined broker/controller for the academic local environment.
- **Spark:** Spark `3.5.x` with PySpark for the first compatibility baseline. Hudi `1.2.x` supports Spark 3.5.x and Java 8+; the Hudi bundle coordinates will be pinned in the Spark job configuration.
- **Hudi:** Hudi `1.2.x`, using Copy-on-Write for Silver and Gold because it is easier to inspect in a student demonstration. Merge-on-Read is documented and tested separately as a comparison exercise.
- **Object storage:** MinIO S3-compatible object storage, with a pinned image tag in Compose. The tag must be pulled and validated on the target computer before an end-to-end release.
- **Airflow:** Apache Airflow `3.4.0`, using the official Compose pattern with PostgreSQL and LocalExecutor for the local academic environment.
- **Dashboard:** Streamlit, because the team can connect directly to Gold files while keeping the dashboard code small enough to defend orally.
- **Runtime:** Docker Compose v2.14 or newer, Python 3.11 for project scripts, and Java selected by the Spark image.

Spark 4.x is not selected for the first baseline because the project needs a stable Hudi/Spark 3.5 integration and a simpler PySpark learning path. Kafka, Airflow, and MinIO tags remain explicit so an image cannot silently change underneath the team.

## 3. Four-student ownership

### Student 1 — ingestion

Owns `ingestion/`. Delivers the greenhouse simulator, event schema, Kafka producer, topic bootstrap, validation, reconnection behavior, demo generation, unit tests, and the ingestion architecture note. Branch: `feature/student-1-ingestion`.

### Student 2 — lakehouse

Owns `lakehouse/` and the Bronze persistence boundary. Delivers MinIO bucket initialization, Bronze layout, Hudi table specifications, record-key and precombine choices, deduplication/upsert validation, and storage inspection scripts. Branch: `feature/student-2-lakehouse`.

### Student 3 — Spark and ML

Owns `spark/`. Delivers DataFrame cleaning, Structured Streaming where justified, SQL analytics, threshold-based anomaly detection, Gold outputs, and an MLlib supervised model with train/test split and RMSE, MAE, and R² evaluation. Branch: `feature/student-3-spark-ml`.

### Student 4 — orchestration and dashboard

Owns `airflow/` and `dashboard/`. Delivers hourly and daily DAGs, retries, logging, Spark task invocation, Gold-data queries, dashboard indicators, alerts, predictions, irrigation recommendations, and the final demo runbook. Branch: `feature/student-4-airflow-dashboard`.

## 4. Shared data contract

Kafka topic: `sensor.measurements.v1`. Serialization: UTF-8 JSON. Every event has `event_id`, `greenhouse_id`, `sensor_id`, `sensor_type`, `value`, `unit`, and UTC ISO-8601 `timestamp`. Optional fields include `quality`, `simulation_scenario`, and `ingested_at`.

The event ID is globally unique. The Hudi record key is `event_id`. The partition path is `event_date=YYYY-MM-DD/greenhouse_id=<id>`. The precombine field is `timestamp` and ties are resolved using `ingested_at`.

Bronze preserves the original JSON event. Silver contains validated typed columns and a `validation_status`. Gold contains current greenhouse indicators, hourly aggregates, anomaly alerts, irrigation recommendations, and prediction outputs.

## 5. Required diagrams

1. Global architecture: `docs/diagrams/01-global-architecture.mmd`.
2. Measurement data flow: `docs/diagrams/02-data-flow.mmd`.
3. Docker infrastructure: `docs/diagrams/03-docker-infrastructure.mmd`.
4. Bronze/Silver/Gold layers: `docs/diagrams/04-medallion-layers.mmd`.
5. Kafka architecture: `docs/diagrams/05-kafka-architecture.mmd`.
6. Hudi architecture: `docs/diagrams/06-hudi-architecture.mmd`.
7. Spark processing: `docs/diagrams/07-spark-processing.mmd`.
8. Airflow DAG: `docs/diagrams/08-airflow-dag.mmd`.
9. Git branching: `docs/diagrams/09-git-branching.mmd`.
10. ML workflow: `docs/diagrams/10-ml-workflow.mmd`.

Each diagram includes a short French explanation in its paired `.md` file.

## 6. Repository structure

The repository separates ownership by module and keeps interfaces in `docs/interfaces.md`. Shared configuration lives in `.env.example`, `docker-compose.yml`, `Makefile`, and `infrastructure/`. Tests are colocated with each module.

## 7. Git and versioning

`main` contains reviewed releases. `develop` contains integrated work. Each student uses the assigned feature branch and opens a pull request into `develop`. Direct pushes to `main` are prohibited. Commit messages follow Conventional Commits.

Planned tags are `v0.1.0` for the foundation, `v0.2.0` for ingestion, `v0.3.0` for storage, `v0.4.0` for Spark and ML, `v0.5.0` for orchestration and dashboard, and `v1.0.0` only after the full test report is complete.

## 8. Roadmap

1. **Phase 1, designed:** architecture, contracts, diagrams, ownership, compatibility decisions.
2. **Phase 2, foundation:** repository layout, Compose, environment template, topic and bucket bootstrap, test skeletons.
3. **Phase 3, modules:** each student implements their owned module and runs its tests.
4. **Phase 4, integration:** connect Kafka to Bronze, Bronze to Spark/Hudi, Hudi to Airflow, and Gold to Streamlit.
5. **Phase 5, validation:** unit, integration, and end-to-end scenarios, including an abnormal event.
6. **Phase 6, finalization:** student guides, French report, release notes, screenshots captured from real execution, and `v1.0.0`.

## 9. Risks

The main risks are memory pressure on Docker Desktop, incompatible Hudi/Spark coordinates, S3 path and credential errors, Airflow initialization failures, and dashboards reading stale Gold data. The mitigation is to pin versions, run `docker compose config`, validate each boundary independently, use health checks, keep a small demo dataset, and record failures instead of presenting placeholders as results.

## 10. Verification sources

The version choices were checked against the Apache Hudi Spark support matrix, Apache Spark documentation, Apache Kafka Docker documentation, Apache Airflow Docker Compose documentation, and MinIO container documentation.

[1]: https://hudi.apache.org/docs/quick-start-guide/ "Apache Hudi Spark Quick Start and Support Matrix"
[2]: https://spark.apache.org/docs/latest/ "Apache Spark documentation"
[3]: https://kafka.apache.org/41/getting-started/docker/ "Apache Kafka Docker documentation"
[4]: https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html "Apache Airflow Docker Compose documentation"
[5]: https://min.io/docs/minio/container/index.html "MinIO container documentation"
