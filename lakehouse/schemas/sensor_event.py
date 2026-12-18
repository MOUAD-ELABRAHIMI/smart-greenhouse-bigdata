"""Schema of one sensor message in Kafka (JSON), and the valid value ranges.

It follows docs/data-dictionary.md.
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

SENSOR_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("greenhouse_id", StringType()),
        StructField("sensor_id", StringType()),
        StructField("sensor_type", StringType()),
        StructField("value", DoubleType()),
        StructField("unit", StringType()),
        StructField("timestamp", StringType()),  # ISO-8601 UTC
    ]
)

# Allowed range for each sensor type: (min, max). Outside = rejected.
VALUE_RANGES = {
    "temperature": (-20.0, 60.0),  # degrees C
    "air_humidity": (0.0, 100.0),  # %
    "soil_moisture": (0.0, 100.0),  # %
    "light_intensity": (0.0, 200000.0),  # lux
}
