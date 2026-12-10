"""Small internal API so Airflow can trigger the same Spark batch job."""
import os, subprocess, threading
from fastapi import FastAPI, HTTPException
app=FastAPI(title="Smart Greenhouse Pipeline API")
state={"last_run":"never","status":"idle","error":None}

def run_job():
    state.update(status="running",error=None)
    cmd=["spark-submit","--packages","org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.1","/opt/smart-greenhouse/spark/transformations/process_batch.py"]
    try:
        subprocess.run(cmd,check=True); state.update(status="success",last_run="completed")
    except Exception as exc: state.update(status="failed",error=str(exc))
@app.get("/health")
def health(): return state
@app.post("/run")
def run():
    if state["status"]=="running": raise HTTPException(409,"pipeline already running")
    threading.Thread(target=run_job,daemon=True).start(); return {"accepted":True}
