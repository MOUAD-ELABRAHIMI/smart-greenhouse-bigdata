"""Physics-driven greenhouse sensor simulator publishing to MQTT or JSONL."""

from __future__ import annotations

import argparse
import json
import logging
import math
import random
import signal
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from config.settings import configure_logging, get_settings

try:
    import paho.mqtt.client as mqtt
except ImportError:  # Allows running offline JSONL generation without paho-mqtt.
    mqtt = None

logger = logging.getLogger(__name__)

ANOMALY_TYPES: tuple[str, ...] = (
    "none",
    "heat_spike",
    "sensor_dropout",
    "rapid_drying",
    "humidity_saturation",
)

SENSORS: dict[str, str] = {
    "temperature": "C",
    "air_humidity": "percent",
    "soil_moisture": "percent",
    "light_intensity": "lux",
}


@dataclass(frozen=True)
class GreenhouseProfile:
    """Agronomic baseline parameters for a simulated greenhouse."""

    greenhouse_id: str
    crop: str
    temp_mean_c: float
    temp_amp_c: float
    humidity_base_pct: float
    humidity_temp_slope: float
    soil_initial_pct: float
    soil_irrigation_trigger_pct: float
    soil_irrigation_target_pct: float
    light_peak_lux: float


DEFAULT_PROFILES: dict[str, GreenhouseProfile] = {
    "serre_01": GreenhouseProfile(
        greenhouse_id="serre_01",
        crop="tomate",
        temp_mean_c=24.0,
        temp_amp_c=5.5,
        humidity_base_pct=65.0,
        humidity_temp_slope=2.1,
        soil_initial_pct=52.0,
        soil_irrigation_trigger_pct=25.0,
        soil_irrigation_target_pct=62.0,
        light_peak_lux=42000.0,
    ),
    "serre_02": GreenhouseProfile(
        greenhouse_id="serre_02",
        crop="fraise",
        temp_mean_c=21.5,
        temp_amp_c=4.5,
        humidity_base_pct=70.0,
        humidity_temp_slope=2.0,
        soil_initial_pct=58.0,
        soil_irrigation_trigger_pct=30.0,
        soil_irrigation_target_pct=68.0,
        light_peak_lux=38000.0,
    ),
    "serre_03": GreenhouseProfile(
        greenhouse_id="serre_03",
        crop="basilic",
        temp_mean_c=25.5,
        temp_amp_c=5.0,
        humidity_base_pct=62.0,
        humidity_temp_slope=1.8,
        soil_initial_pct=48.0,
        soil_irrigation_trigger_pct=24.0,
        soil_irrigation_target_pct=58.0,
        light_peak_lux=44000.0,
    ),
}


def profile_for(greenhouse_id: str) -> GreenhouseProfile:
    """Return configured agronomic profile or a deterministic fallback."""
    if greenhouse_id in DEFAULT_PROFILES:
        return DEFAULT_PROFILES[greenhouse_id]
    return GreenhouseProfile(
        greenhouse_id=greenhouse_id,
        crop="generic",
        temp_mean_c=23.0,
        temp_amp_c=5.0,
        humidity_base_pct=65.0,
        humidity_temp_slope=2.0,
        soil_initial_pct=50.0,
        soil_irrigation_trigger_pct=25.0,
        soil_irrigation_target_pct=60.0,
        light_peak_lux=40000.0,
    )


class GreenhouseSimulator:
    """Stateful multi-greenhouse simulator with diurnal cycles and irrigation."""

    def __init__(
        self,
        greenhouses: int = 3,
        seed: int = 7,
        start_time: datetime | None = None,
        step_minutes: int = 5,
    ) -> None:
        self._rng = random.Random(seed)
        self._greenhouse_ids = [f"serre_{i + 1:02d}" for i in range(greenhouses)]
        self._profiles = {gid: profile_for(gid) for gid in self._greenhouse_ids}
        self._soil_state = {
            gid: self._profiles[gid].soil_initial_pct for gid in self._greenhouse_ids
        }
        self._current_time = (start_time or datetime.now(timezone.utc)).replace(microsecond=0)
        self._step = timedelta(minutes=step_minutes)
        self._cycle = 0

    def step_cycle(
        self,
        anomaly: str = "none",
        anomaly_greenhouse: str = "serre_01",
    ) -> list[dict[str, Any]]:
        """Advance simulation by one time step across all greenhouses."""
        if anomaly not in ANOMALY_TYPES:
            raise ValueError(f"unsupported anomaly type: {anomaly}")

        ts_iso = self._current_time.isoformat().replace("+00:00", "Z")
        hour_frac = self._current_time.hour + self._current_time.minute / 60.0
        # Peak solar radiation near 14:00 UTC, trough near 02:00 UTC.
        diurnal_phase = math.sin(2.0 * math.pi * (hour_frac - 8.0) / 24.0)
        daylight = max(0.0, math.sin(math.pi * max(0.0, min(12.0, hour_frac - 6.0)) / 12.0))

        batch: list[dict[str, Any]] = []
        for gid in self._greenhouse_ids:
            prof = self._profiles[gid]
            temp = prof.temp_mean_c + prof.temp_amp_c * diurnal_phase + self._rng.gauss(0.0, 0.35)
            humidity = (
                prof.humidity_base_pct
                - prof.humidity_temp_slope * (temp - prof.temp_mean_c)
                + self._rng.gauss(0.0, 1.2)
            )
            humidity = max(15.0, min(99.0, humidity))
            light = max(0.0, prof.light_peak_lux * daylight + self._rng.gauss(0.0, 250.0))

            evaporation = 0.08 + max(0.0, temp - 15.0) * 0.015 + (light / 45000.0) * 0.2
            soil = self._soil_state[gid] - evaporation + self._rng.gauss(0.0, 0.25)
            scenario = "normal"

            if soil <= prof.soil_irrigation_trigger_pct:
                soil = prof.soil_irrigation_target_pct + self._rng.gauss(0.0, 0.5)
                scenario = "irrigation"

            if gid == anomaly_greenhouse and anomaly != "none":
                if anomaly == "heat_spike":
                    temp = round(41.5 + self._rng.gauss(0.0, 0.4), 2)
                    scenario = "heat_spike"
                elif anomaly == "rapid_drying":
                    soil = round(max(4.0, 8.0 + self._rng.gauss(0.0, 0.3)), 2)
                    scenario = "low_soil_moisture"
                elif anomaly == "humidity_saturation":
                    humidity = round(min(99.5, 95.5 + self._rng.gauss(0.0, 0.4)), 2)
                    scenario = "humidity_saturation"
                elif anomaly == "sensor_dropout":
                    scenario = "sensor_dropout"

            soil = max(0.0, min(100.0, soil))
            self._soil_state[gid] = soil

            readings = {
                "temperature": round(temp, 2),
                "air_humidity": round(humidity, 2),
                "soil_moisture": round(soil, 2),
                "light_intensity": round(light, 2),
            }

            for sensor_type, value in readings.items():
                if (
                    gid == anomaly_greenhouse
                    and anomaly == "sensor_dropout"
                    and sensor_type == "temperature"
                ):
                    continue
                batch.append(
                    {
                        "event_id": str(uuid.uuid4()),
                        "greenhouse_id": gid,
                        "sensor_id": f"{gid}_{sensor_type}",
                        "sensor_type": sensor_type,
                        "value": value,
                        "unit": SENSORS[sensor_type],
                        "timestamp": ts_iso,
                        "simulation_scenario": scenario,
                    }
                )

        self._current_time += self._step
        self._cycle += 1
        return batch


def generate_events(
    greenhouses: int = 3,
    events: int = 12,
    seed: int = 7,
    anomaly: str = "rapid_drying",
    anomaly_at_cycle: int | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield simulated events for `events` cycles across `greenhouses`."""
    sim = GreenhouseSimulator(greenhouses=greenhouses, seed=seed)
    target_cycle = (events - 1) if anomaly_at_cycle is None else anomaly_at_cycle
    for cycle_idx in range(events):
        cycle_anomaly = anomaly if cycle_idx == target_cycle else "none"
        yield from sim.step_cycle(anomaly=cycle_anomaly)


def publish_mqtt(
    greenhouses: int,
    cycles: int,
    interval_seconds: float,
    seed: int,
    anomaly: str,
    anomaly_at_cycle: int | None,
    continuous: bool,
) -> None:
    """Publish simulated sensor readings to Mosquitto MQTT topics."""
    if mqtt is None:
        raise RuntimeError("paho-mqtt is required to publish over MQTT")

    settings = get_settings()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="greenhouse-simulator")
    client.connect(settings.mqtt_broker_host, settings.mqtt_broker_port, keepalive=60)
    client.loop_start()

    running = True

    def _stop(_signum: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    sim = GreenhouseSimulator(greenhouses=greenhouses, seed=seed)
    cycle_idx = 0
    total_published = 0
    try:
        while running and (continuous or cycle_idx < cycles):
            inject = (
                anomaly
                if (
                    anomaly != "none"
                    and anomaly_at_cycle is not None
                    and cycle_idx == anomaly_at_cycle
                )
                or (
                    not continuous
                    and anomaly != "none"
                    and anomaly_at_cycle is None
                    and cycle_idx == cycles - 1
                )
                else "none"
            )
            batch = sim.step_cycle(anomaly=inject)
            for event in batch:
                topic = (
                    f"{settings.mqtt_topic_prefix}/"
                    f"{event['greenhouse_id']}/capteurs/{event['sensor_type']}"
                )
                info = client.publish(topic, json.dumps(event), qos=1)
                info.wait_for_publish(timeout=5)
                total_published += 1
            cycle_idx += 1
            if running and (continuous or cycle_idx < cycles) and interval_seconds > 0:
                time.sleep(interval_seconds)
    finally:
        client.loop_stop()
        client.disconnect()
        logger.info(
            "Simulator stopped after %d cycles (%d MQTT messages)", cycle_idx, total_published
        )


def main() -> None:
    """Parse CLI arguments and run MQTT publisher or JSONL export."""
    configure_logging()
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Simulate greenhouse sensor telemetry.")
    parser.add_argument("--greenhouses", type=int, default=3)
    parser.add_argument("--events", type=int, default=12, help="Number of simulation cycles")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--interval", type=float, default=settings.simulator_interval_seconds)
    parser.add_argument("--continuous", action="store_true", help="Run continuously until stopped")
    parser.add_argument("--anomaly", choices=ANOMALY_TYPES, default="rapid_drying")
    parser.add_argument("--anomaly-at-cycle", type=int, default=None)
    parser.add_argument("--output", type=Path, help="Write JSONL file instead of MQTT publish")
    args = parser.parse_args()

    if args.output:
        rows = list(
            generate_events(
                greenhouses=args.greenhouses,
                events=args.events,
                seed=args.seed,
                anomaly=args.anomaly,
                anomaly_at_cycle=args.anomaly_at_cycle,
            )
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        payload = "\n".join(json.dumps(row) for row in rows)
        args.output.write_text(f"{payload}\n", encoding="utf-8")
        logger.info("Wrote %d simulated events to %s", len(rows), args.output)
        return

    publish_mqtt(
        greenhouses=args.greenhouses,
        cycles=args.events,
        interval_seconds=args.interval,
        seed=args.seed,
        anomaly=args.anomaly
        if not args.continuous or args.anomaly_at_cycle is not None
        else "none",
        anomaly_at_cycle=args.anomaly_at_cycle,
        continuous=args.continuous,
    )


if __name__ == "__main__":
    main()
