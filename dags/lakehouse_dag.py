"""Airflow DAG: download -> bronze -> clean -> QUALITY GATE -> silver merge -> gold.

If the quality task fails, Airflow marks it failed and the downstream tasks (silver_merge, gold)
never run, so bad data cannot reach Silver or Gold. Every task is safe to re-run (idempotent).
Trigger from the UI with a config such as {"month": "2025-02"}.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = os.environ.get("PROJECT_DIR", "/opt/project")
RUN = f"cd {PROJECT} && PYTHONPATH=src python -m lakehouse.run_pipeline --month {{{{ params.month }}}} --stage"

default_args = {"owner": "tushar", "retries": 2, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="lakehouse_dq_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"month": "2025-01"},
    tags=["lakehouse", "delta", "data-quality"],
) as dag:
    download = BashOperator(
        task_id="download",
        bash_command=f"cd {PROJECT} && python scripts/download_data.py --months {{{{ params.month }}}} --zones --xml",
    )
    bronze = BashOperator(task_id="bronze", bash_command=f"{RUN} bronze")
    silver_clean = BashOperator(task_id="silver_clean", bash_command=f"{RUN} silver_clean")
    # No retries on the gate: bad data will not fix itself by running the check again.
    quality_gate = BashOperator(task_id="quality_gate", bash_command=f"{RUN} quality", retries=0)
    silver_merge = BashOperator(task_id="silver_merge", bash_command=f"{RUN} silver_merge")
    gold = BashOperator(task_id="gold", bash_command=f"{RUN} gold")

    download >> bronze >> silver_clean >> quality_gate >> silver_merge >> gold
