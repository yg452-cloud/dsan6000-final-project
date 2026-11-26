"""Airflow DAG: the monthly update as dependent tasks.

Owner: D | Proposal step: 8 (Week 11 ETL and Airflow)
Needs an Airflow environment with this package installed (pip install -e .); Airflow is not in
requirements.txt. Each task calls one function from colombia_impo.incremental.update_month.
Task order: find_new_months -> clean_month -> refresh_benchmarks -> score_month -> register
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def _not_written_yet(**_: object) -> None:
    raise NotImplementedError("D: replace with calls into colombia_impo.incremental.update_month")


with DAG(
    dag_id="colombia_impo_monthly_update",
    start_date=datetime(2026, 11, 1),
    schedule=None,            # triggered manually for the demo
    catchup=False,
    tags=["dsan6000"],
) as dag:
    find_new = PythonOperator(task_id="find_new_months", python_callable=_not_written_yet)
    clean = PythonOperator(task_id="clean_month", python_callable=_not_written_yet)
    benchmarks = PythonOperator(task_id="refresh_benchmarks", python_callable=_not_written_yet)
    score = PythonOperator(task_id="score_month", python_callable=_not_written_yet)
    register = PythonOperator(task_id="register_success", python_callable=_not_written_yet)

    find_new >> clean >> benchmarks >> score >> register
