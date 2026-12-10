# Data dictionary

| Field | Type | Meaning | Contract |
|---|---|---|---|
| `event_id` | string | Unique measurement identifier | Required, Hudi record key |
| `greenhouse_id` | string | Greenhouse identifier | Required, partition dimension |
| `sensor_id` | string | Sensor identifier | Required |
| `sensor_type` | enum | `temperature`, `air_humidity`, `soil_moisture`, or `light_intensity` | Required |
| `value` | double | Numeric measurement | Required |
| `unit` | string | Measurement unit | Required |
| `timestamp` | ISO-8601 UTC | Sensor event time | Required, precombine candidate |
| `ingested_at` | ISO-8601 UTC | Persistence time | Added at Bronze boundary |
| `validation_status` | enum | `valid` or reason for rejection | Silver |
| `alert_type` | string | Detected abnormal condition | Gold alerts |
| `prediction_horizon_minutes` | integer | Forecast horizon | Gold predictions |
