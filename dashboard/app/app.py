"""Streamlit dashboard displaying Gold-layer greenhouse analytics and predictions."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

from config.settings import get_settings

SENSOR_COLUMNS: tuple[str, ...] = (
    "temperature",
    "air_humidity",
    "soil_moisture",
    "light_intensity",
)


def load_rows(base_dir: Path, name: str) -> pd.DataFrame:
    """Load newline-delimited JSON rows exported by Spark into a DataFrame."""
    folder = base_dir / name
    if not folder.exists():
        return pd.DataFrame()
    rows = []
    for file_path in folder.glob("*.json"):
        for line in file_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append(json.loads(line))
    return pd.DataFrame(rows)


def main() -> None:
    """Render the Smart Greenhouse Streamlit dashboard."""
    settings = get_settings()
    base_dir = Path(settings.dashboard_gold_dir)

    st.set_page_config(page_title="Smart Greenhouse", layout="wide")
    st.markdown(
        "<style>.main{background:#f6f8f5}.block-container{padding-top:2rem}"
        ".metric-card{background:white;border-radius:14px;padding:1rem;"
        "border:1px solid #dfe8df}</style>",
        unsafe_allow_html=True,
    )
    st.title("Smart Greenhouse")
    st.caption("Monitoring agricole - donnees Gold issues du pipeline Kafka -> MinIO -> Spark/Hudi")

    hourly = load_rows(base_dir, "greenhouse_hourly")
    alerts = load_rows(base_dir, "alerts")
    predictions = load_rows(base_dir, "predictions")

    if hourly.empty:
        st.warning(
            "Aucune donnee Gold disponible. Lancez la simulation puis le DAG ou le pipeline Spark."
        )
        st.stop()

    for col in SENSOR_COLUMNS:
        if col not in hourly:
            hourly[col] = None

    latest = hourly.sort_values("hour").groupby("greenhouse_id", as_index=False).tail(1)
    cols = st.columns(4)
    metrics = [
        ("Serres", latest["greenhouse_id"].nunique(), "unites"),
        ("Temperature moyenne", f"{latest.temperature.mean():.1f} C", "derniere mesure"),
        ("Humidite du sol", f"{latest.soil_moisture.mean():.1f} %", "derniere mesure"),
        ("Alertes", len(alerts), "Gold"),
    ]
    for column, (label, value, help_text) in zip(cols, metrics):
        column.metric(label, value, help_text)

    st.subheader("Etat des serres")
    renamed = latest[
        ["greenhouse_id", "temperature", "air_humidity", "soil_moisture", "light_intensity"]
    ].rename(
        columns={
            "greenhouse_id": "Serre",
            "temperature": "Temp. C",
            "air_humidity": "Air %",
            "soil_moisture": "Sol %",
            "light_intensity": "Lumiere lux",
        }
    )
    st.dataframe(renamed, use_container_width=True, hide_index=True)

    st.subheader("Historique")
    selected = st.selectbox("Serre", sorted(hourly.greenhouse_id.unique()))
    history = hourly[hourly.greenhouse_id == selected].sort_values("hour").set_index("hour")
    st.line_chart(history[["temperature", "air_humidity", "soil_moisture"]])

    st.subheader("Alertes")
    if alerts.empty:
        st.success("Aucune alerte dans Gold.")
    else:
        st.dataframe(alerts, use_container_width=True, hide_index=True)

    st.subheader("Previsions et irrigation")
    if predictions.empty:
        st.info("Aucune prevision ML disponible.")
    else:
        st.dataframe(predictions, use_container_width=True, hide_index=True)
        st.caption(
            "Recommandation: irriguer lorsque l'humidite du sol est sous 20 %. "
            "Ce seuil est configurable dans Spark."
        )


if __name__ == "__main__":
    main()
