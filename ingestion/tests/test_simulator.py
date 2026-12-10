from ingestion.simulator.simulator import generate_events

def test_generates_three_greenhouses_and_required_fields():
    rows = list(generate_events(greenhouses=3, events=3, seed=1))
    assert {row["greenhouse_id"] for row in rows} == {"serre_01", "serre_02", "serre_03"}
    assert all({"event_id", "greenhouse_id", "sensor_id", "sensor_type", "value", "unit", "timestamp"} <= row.keys() for row in rows)

def test_includes_demo_abnormal_condition():
    rows = list(generate_events(greenhouses=3, events=3, seed=1))
    assert any(row["simulation_scenario"] == "low_soil_moisture" for row in rows)
