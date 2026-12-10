"""Deterministic-friendly greenhouse event simulator for local demos."""
import argparse, json, random, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

SENSORS = {
    "temperature": ("C", 18.0, 32.0),
    "air_humidity": ("percent", 35.0, 85.0),
    "soil_moisture": ("percent", 20.0, 80.0),
    "light_intensity": ("lux", 1000.0, 45000.0),
}

def generate_events(greenhouses=3, events=12, seed=7):
    rng = random.Random(seed)
    start = datetime.now(timezone.utc).replace(microsecond=0)
    for index in range(events):
        greenhouse = f"serre_{index % greenhouses + 1:02d}"
        for sensor_type, (unit, low, high) in SENSORS.items():
            value = round(rng.uniform(low, high), 2)
            if index == events - 1 and sensor_type == "soil_moisture":
                value = 8.0
            yield {
                "event_id": str(uuid.uuid4()),
                "greenhouse_id": greenhouse,
                "sensor_id": f"{greenhouse}_{sensor_type}",
                "sensor_type": sensor_type,
                "value": value,
                "unit": unit,
                "timestamp": (start + timedelta(minutes=index)).isoformat().replace("+00:00", "Z"),
                "simulation_scenario": "low_soil_moisture" if value == 8.0 else "normal",
            }

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--greenhouses", type=int, default=3)
    parser.add_argument("--events", type=int, default=12)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    rows = list(generate_events(args.greenhouses, args.events))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
    else:
        print("\n".join(json.dumps(row) for row in rows))

if __name__ == "__main__":
    main()
