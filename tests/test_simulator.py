"""Unit tests for the physics-based greenhouse sensor simulator."""

from __future__ import annotations

from datetime import datetime, timezone

from ingestion.simulator.simulator import GreenhouseSimulator, generate_events


def test_generates_three_greenhouses_and_required_fields() -> None:
    """Verify simulated output covers all greenhouses and required contract keys."""
    rows = list(generate_events(greenhouses=3, events=3, seed=1))
    assert {row["greenhouse_id"] for row in rows} == {"serre_01", "serre_02", "serre_03"}
    required = {
        "event_id",
        "greenhouse_id",
        "sensor_id",
        "sensor_type",
        "value",
        "unit",
        "timestamp",
    }
    assert all(required <= row.keys() for row in rows)


def test_includes_demo_abnormal_condition() -> None:
    """Verify default finite run injects a low-soil-moisture event."""
    rows = list(generate_events(greenhouses=3, events=3, seed=1))
    assert any(row["simulation_scenario"] == "low_soil_moisture" for row in rows)


def test_seed_reproducibility() -> None:
    """Verify identical seeds produce identical physical readings."""
    start = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
    sim_a = GreenhouseSimulator(greenhouses=2, seed=42, start_time=start)
    sim_b = GreenhouseSimulator(greenhouses=2, seed=42, start_time=start)
    vals_a = [row["value"] for row in sim_a.step_cycle()]
    vals_b = [row["value"] for row in sim_b.step_cycle()]
    assert vals_a == vals_b


def test_diurnal_light_and_soil_irrigation_recovery() -> None:
    """Verify daytime light exceeds night and irrigation restores dry soil."""
    night_sim = GreenhouseSimulator(
        greenhouses=1,
        seed=5,
        start_time=datetime(2026, 12, 14, 2, 0, tzinfo=timezone.utc),
    )
    day_sim = GreenhouseSimulator(
        greenhouses=1,
        seed=5,
        start_time=datetime(2026, 12, 14, 13, 0, tzinfo=timezone.utc),
    )
    night_lux = next(
        r["value"] for r in night_sim.step_cycle() if r["sensor_type"] == "light_intensity"
    )
    day_lux = next(
        r["value"] for r in day_sim.step_cycle() if r["sensor_type"] == "light_intensity"
    )
    assert day_lux > night_lux

    # Run enough steps to trigger evaporation down to irrigation threshold and observe recovery.
    soil_series = []
    for _ in range(180):
        batch = day_sim.step_cycle()
        soil_series.append(next(r["value"] for r in batch if r["sensor_type"] == "soil_moisture"))
    assert min(soil_series) < 35.0
    assert max(soil_series[1:]) > soil_series[0]


def test_anomaly_injections() -> None:
    """Verify heat_spike, humidity_saturation, and sensor_dropout anomalies."""
    start = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)

    heat = GreenhouseSimulator(greenhouses=1, seed=1, start_time=start).step_cycle(
        anomaly="heat_spike",
        anomaly_greenhouse="serre_01",
    )
    assert next(r["value"] for r in heat if r["sensor_type"] == "temperature") > 38.0

    humid = GreenhouseSimulator(greenhouses=1, seed=1, start_time=start).step_cycle(
        anomaly="humidity_saturation",
        anomaly_greenhouse="serre_01",
    )
    assert next(r["value"] for r in humid if r["sensor_type"] == "air_humidity") > 90.0

    dropout = GreenhouseSimulator(greenhouses=1, seed=1, start_time=start).step_cycle(
        anomaly="sensor_dropout",
        anomaly_greenhouse="serre_01",
    )
    assert all(r["sensor_type"] != "temperature" for r in dropout)
