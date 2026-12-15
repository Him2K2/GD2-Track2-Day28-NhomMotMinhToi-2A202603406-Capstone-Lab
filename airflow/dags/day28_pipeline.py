"""Hai DAG điều phối pipeline Day 28. Dữ liệu KHÔNG đi qua Airflow: mỗi task là một POST idempotent tới pipeline.

day28_data : cdc_to_bronze (ShortCircuit) -> bronze_to_silver -> contract_check -> silver_to_gold -> publish  (mỗi phút)
day28_docs : docs_bronze (ShortCircuit) -> docs_silver -> docs_contract -> docs_embed                       (mỗi 10 phút)
HTTP 422 (vi phạm contract) -> AirflowFailException: task fail NGAY, không retry; task sau = upstream_failed.
"""
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
TOKEN = os.environ["PIPELINE_TOKEN"]


def call(step: str, **ctx):
    r = requests.post(f"{PIPELINE_URL}/steps/{step}", json={"airflow_run_id": ctx["run_id"]},
                      headers={"Authorization": f"Bearer {TOKEN}"}, timeout=180)
    if r.status_code == 422:
        raise AirflowFailException(f"{step}: vi phạm data contract -> {r.text[:1500]}")
    r.raise_for_status()
    body = r.json()
    print(f"{step} -> {body}")
    return body


def changed(step: str, **ctx) -> bool:
    return bool(call(step, **ctx).get("changed"))


default_args = {"owner": "data", "retries": 2, "retry_delay": timedelta(seconds=20)}

with DAG("day28_data", start_date=datetime(2026, 1, 1), schedule="* * * * *", catchup=False, max_active_runs=1,
         default_args=default_args, dagrun_timeout=timedelta(minutes=5), tags=["day28"]) as data_dag:
    bronze = ShortCircuitOperator(task_id="cdc_to_bronze", python_callable=changed, op_kwargs={"step": "bronze"})
    silver = PythonOperator(task_id="bronze_to_silver", python_callable=call, op_kwargs={"step": "silver"})
    contract = PythonOperator(task_id="contract_check", python_callable=call, op_kwargs={"step": "contract"})
    gold = PythonOperator(task_id="silver_to_gold", python_callable=call, op_kwargs={"step": "gold"})
    publish = PythonOperator(task_id="publish", python_callable=call, op_kwargs={"step": "publish"})
    bronze >> silver >> contract >> gold >> publish

with DAG("day28_docs", start_date=datetime(2026, 1, 1), schedule="*/10 * * * *", catchup=False, max_active_runs=1,
         default_args=default_args, dagrun_timeout=timedelta(minutes=10), tags=["day28"]) as docs_dag:
    d_bronze = ShortCircuitOperator(task_id="docs_bronze", python_callable=changed, op_kwargs={"step": "docs_bronze"})
    d_silver = PythonOperator(task_id="docs_silver", python_callable=call, op_kwargs={"step": "docs_silver"})
    d_contract = PythonOperator(task_id="docs_contract", python_callable=call, op_kwargs={"step": "docs_contract"})
    d_embed = PythonOperator(task_id="docs_embed", python_callable=call, op_kwargs={"step": "docs_embed"})
    d_bronze >> d_silver >> d_contract >> d_embed
