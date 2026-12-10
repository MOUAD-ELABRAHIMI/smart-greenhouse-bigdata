"""Hourly DAG that triggers the internal Spark pipeline API and verifies completion."""
from datetime import datetime
from urllib.request import Request, urlopen
import json, time
from airflow import DAG
from airflow.operators.python import PythonOperator

def trigger_pipeline():
    req=Request("http://pipeline-api:8000/run",method="POST")
    with urlopen(req,timeout=20) as response:
        if response.status >= 300: raise RuntimeError(response.read().decode())

def wait_for_pipeline():
    for _ in range(60):
        with urlopen("http://pipeline-api:8000/health",timeout=10) as response: state=json.load(response)
        if state["status"] == "success": return
        if state["status"] == "failed": raise RuntimeError(state.get("error"))
        time.sleep(10)
    raise TimeoutError("Spark pipeline did not finish in 10 minutes")

with DAG("hourly_greenhouse_pipeline",start_date=datetime(2026,1,1),schedule="@hourly",catchup=False,default_args={"retries":2},tags=["smart-greenhouse"]) as dag:
    trigger=PythonOperator(task_id="trigger_spark_hudi_processing",python_callable=trigger_pipeline)
    verify=PythonOperator(task_id="verify_gold_outputs",python_callable=wait_for_pipeline)
    trigger >> verify
