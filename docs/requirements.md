# Requirements

## Functional requirements

- Simulate at least three greenhouses and four sensor types.
- Publish validated events to Kafka.
- Preserve raw events in Bronze object storage.
- Produce Silver and Gold Hudi datasets.
- Detect configurable abnormal conditions.
- Train and evaluate a genuine Spark MLlib soil-moisture model.
- Schedule hourly and daily processing with Airflow.
- Display current indicators, history, alerts, predictions, and irrigation recommendations from Gold data.

## Non-functional requirements

The project must be reproducible on Windows Docker Desktop, use pinned essential images, keep secrets out of Git, expose health checks where possible, provide tests at multiple levels, and distinguish designed, implemented, tested, integrated, and completed states.
