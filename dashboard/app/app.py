"""Streamlit dashboard displaying Gold-layer greenhouse analytics and predictions."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

from config.settings import get_settings

SENSOR_COLS = ["temperature", "air_humidity", "soil_moisture", "light_intensity"]
CHART_COLS = ["temperature", "air_humidity", "soil_moisture"]


def resolve_gold_base() -> Path:
    """Resolve the Gold data directory from settings or local fallbacks."""
    settings_dir = Path(get_settings().dashboard_gold_dir)
    candidates = [
        settings_dir,
        Path("/data/gold"),
        Path(__file__).resolve().parent / "data" / "gold",
        Path(__file__).resolve().parent.parent / "data" / "gold",
        Path.cwd() / "data" / "gold",
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return settings_dir


def load_rows(base_dir: Path, folder_name: str) -> pd.DataFrame:
    """Load JSON or newline-delimited JSON rows exported by Spark into a DataFrame."""
    folder = base_dir / folder_name
    if not folder.exists():
        return pd.DataFrame()

    rows: list[dict] = []
    for json_file in sorted(folder.glob("*.json")):
        raw_text = json_file.read_text(encoding="utf-8", errors="replace").strip()
        if not raw_text:
            continue
        try:
            payload = json.loads(raw_text)
            if isinstance(payload, list):
                rows.extend(item for item in payload if isinstance(item, dict))
            elif isinstance(payload, dict):
                rows.append(payload)
            continue
        except json.JSONDecodeError:
            pass

        for line_num, line in enumerate(raw_text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
                if isinstance(item, dict):
                    rows.append(item)
            except json.JSONDecodeError as exc:
                st.warning(f"Ligne ignorée dans {json_file.name}:{line_num} ({exc})")

    return pd.DataFrame(rows)


def main() -> None:
    """Render the Smart Greenhouse Streamlit dashboard."""
    st.set_page_config(
        page_title="Smart Greenhouse",
        page_icon="🌱",
        layout="wide",
    )

    st.markdown(
        """
        <style>
            .main { background: #f6f8f5; }
            .block-container { padding-top: 2rem; }
            .metric-card {
                background: white;
                border-radius: 14px;
                padding: 1rem;
                border: 1px solid #dfe8df;
            }
        </style>
        """,
        unsafe_allow_html=True,
    )

    st.title("Smart Greenhouse")
    st.caption("Monitoring agricole — données Gold issues du pipeline Kafka → MinIO → Spark/Hudi")

    gold_base = resolve_gold_base()
    st.caption(f"Source Gold : `{gold_base}`")

    _, top_right = st.columns([6, 1])
    with top_right:
        if st.button("Actualiser", use_container_width=True):
            st.rerun()

    hourly = load_rows(gold_base, "greenhouse_hourly")
    alerts = load_rows(gold_base, "alerts")
    predictions = load_rows(gold_base, "predictions")

    if hourly.empty:
        st.warning("Aucune donnée Gold disponible. Lancez la simulation puis le DAG ou le pipeline Spark.")
        st.stop()

    if "greenhouse_id" not in hourly.columns:
        st.error("Colonne manquante dans greenhouse_hourly : `greenhouse_id`.")
        st.stop()

    if "hour" in hourly.columns:
        hourly["hour_dt"] = pd.to_datetime(hourly["hour"], errors="coerce", utc=True)
    else:
        hourly["hour_dt"] = pd.NaT

    for col in SENSOR_COLS:
        if col not in hourly.columns:
            hourly[col] = pd.NA
        else:
            hourly[col] = pd.to_numeric(hourly[col], errors="coerce")

    latest_hour = hourly["hour_dt"].max()
    if pd.notna(latest_hour):
        st.caption(f"Dernière donnée Gold : `{latest_hour.strftime('%Y-%m-%d %H:%M UTC')}`")

    hourly_sorted = hourly.sort_values(["hour_dt", "greenhouse_id"], na_position="last")
    latest = hourly_sorted.groupby("greenhouse_id", as_index=False).tail(1)

    avg_temp = latest["temperature"].mean()
    avg_soil = latest["soil_moisture"].mean()

    kpi_cols = st.columns(4)
    kpi_items = [
        ("Serres", int(latest["greenhouse_id"].nunique()), "unités actives"),
        ("Température moyenne", f"{avg_temp:.1f} °C" if pd.notna(avg_temp) else "N/A", "dernière mesure"),
        ("Humidité du sol", f"{avg_soil:.1f} %" if pd.notna(avg_soil) else "N/A", "dernière mesure"),
        ("Alertes", len(alerts), "Gold"),
    ]
    for col_ui, (label, value, help_text) in zip(kpi_cols, kpi_items):
        col_ui.metric(label, value, help_text)

    st.subheader("État des serres")
    display_cols = ["greenhouse_id", *SENSOR_COLS]
    st.dataframe(
        latest[display_cols].rename(
            columns={
                "greenhouse_id": "Serre",
                "temperature": "Temp. °C",
                "air_humidity": "Air %",
                "soil_moisture": "Sol %",
                "light_intensity": "Lumière lux",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

    st.subheader("Historique")
    greenhouses = sorted(hourly["greenhouse_id"].dropna().unique())
    if greenhouses:
        selected_greenhouse = st.selectbox("Serre", greenhouses)
        history_df = hourly[hourly["greenhouse_id"] == selected_greenhouse].copy()
        if history_df["hour_dt"].notna().any():
            history_df = history_df.sort_values("hour_dt").set_index("hour_dt")
        elif "hour" in history_df.columns:
            history_df = history_df.sort_values("hour").set_index("hour")
        st.line_chart(history_df[CHART_COLS])

    st.subheader("Alertes")
    if alerts.empty:
        st.success("Aucune alerte dans Gold.")
    else:
        st.dataframe(alerts, use_container_width=True, hide_index=True)

    st.subheader("Prévisions et irrigation")
    if predictions.empty:
        st.info("Aucune prédiction ML disponible.")
    else:
        st.dataframe(predictions, use_container_width=True, hide_index=True)
        st.caption(
            "Recommandation : irriguer lorsque l'humidité du sol est sous 20 %. "
            "Ce seuil est configurable dans Spark."
        )


if __name__ == "__main__":
    main()
