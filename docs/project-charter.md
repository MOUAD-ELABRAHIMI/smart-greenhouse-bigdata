# Project charter

Smart Greenhouse is a four-student academic Big Data project. Its purpose is to demonstrate a complete sensor-to-dashboard pipeline for greenhouse monitoring and prediction.

The release target is a reproducible Docker Compose environment that can generate demo events, ingest them through Kafka, store Bronze data in MinIO, process Silver and Gold Hudi tables with Spark, orchestrate jobs with Airflow, and display Gold results in Streamlit.

The project excludes production claims, real agronomic guarantees, and fabricated measurements or results. Simulated data is used to exercise the architecture and its limitations are documented.
