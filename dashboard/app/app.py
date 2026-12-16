import json
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Smart Greenhouse", page_icon="🌱", layout="wide")
st.markdown("""<style>.main{background:#f6f8f5}.block-container{padding-top:2rem}.metric-card{background:white;border-radius:14px;padding:1rem;border:1px solid #dfe8df}</style>""", unsafe_allow_html=True)
st.title("Smart Greenhouse")
st.caption("Monitoring agricole — données Gold issues du pipeline Kafka → MinIO → Spark/Hudi")
base=Path("/data/gold")
def load_rows(name):
    folder=base/name
    if not folder.exists(): return pd.DataFrame()
    rows=[]
    for f in folder.glob("*.json"):
        text=f.read_text()
        try:
            payload=json.loads(text)
            if isinstance(payload,list):
                rows.extend(payload)
            elif isinstance(payload,dict):
                rows.append(payload)
        except json.JSONDecodeError:
            for line in text.splitlines():
                if line.strip(): rows.append(json.loads(line))
    return pd.DataFrame(rows)
hourly=load_rows("greenhouse_hourly"); alerts=load_rows("alerts"); predictions=load_rows("predictions")
if hourly.empty:
    st.warning("Aucune donnée Gold disponible. Lancez la simulation puis le DAG ou le pipeline Spark.")
    st.stop()
for col in ["temperature","air_humidity","soil_moisture","light_intensity"]:
    if col not in hourly: hourly[col]=None
latest=hourly.sort_values("hour").groupby("greenhouse_id",as_index=False).tail(1)
cols=st.columns(4)
metrics=[("Serres",latest["greenhouse_id"].nunique(),"unités"),("Température moyenne",f"{latest.temperature.mean():.1f} °C","dernière mesure"),("Humidité du sol",f"{latest.soil_moisture.mean():.1f} %","dernière mesure"),("Alertes",len(alerts),"Gold")]
for c,(label,value,help_text) in zip(cols,metrics): c.metric(label,value,help_text)
st.subheader("État des serres")
st.dataframe(latest[["greenhouse_id","temperature","air_humidity","soil_moisture","light_intensity"]].rename(columns={"greenhouse_id":"Serre","temperature":"Temp. °C","air_humidity":"Air %","soil_moisture":"Sol %","light_intensity":"Lumière lux"}),use_container_width=True,hide_index=True)
st.subheader("Historique")
selected=st.selectbox("Serre",sorted(hourly.greenhouse_id.unique()))
h=hourly[hourly.greenhouse_id==selected].sort_values("hour").set_index("hour")
st.line_chart(h[["temperature","air_humidity","soil_moisture"]])
st.subheader("Alertes")
if alerts.empty: st.success("Aucune alerte dans Gold.")
else: st.dataframe(alerts,use_container_width=True,hide_index=True)
st.subheader("Prévisions et irrigation")
if predictions.empty: st.info("Aucune prédiction ML disponible.")
else:
    st.dataframe(predictions,use_container_width=True,hide_index=True)
    st.caption("Recommandation: irriguer lorsque l'humidité du sol est sous 20 %. Ce seuil est configurable dans Spark.")
