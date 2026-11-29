"""Manually trigger one monthly update. XCom carries registry metadata and row counts."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from colombia_impo.common.config import load_settings
from colombia_impo.common.spark_session import build_spark
from colombia_impo.incremental.registry import RegistryEntry
from colombia_impo.incremental.update_month import (
    STAGES, begin_month, finish_month, parse_month, record_failure, run_stage,
)


def _find(params, **_):
    year, month = parse_month(params["month"])
    entry = begin_month(load_settings(), year, month, params["force"])
    if entry.status == "success":
        raise AirflowSkipException(f"{params['month']} already succeeded for this ETag")
    return asdict(entry)


def _stage(stage, previous, params, **_):
    settings, entry = load_settings(), RegistryEntry(**previous)
    try:
        with build_spark(f"colombia-impo-{stage}", params["master"], settings.aws_region) as spark:
            result = run_stage(stage, spark, settings, entry)
        return asdict(result)
    except Exception as error:
        record_failure(settings, entry, error)
        raise


def _register(previous, **_):
    settings, entry = load_settings(), RegistryEntry(**previous)
    try:
        return asdict(finish_month(settings, entry))
    except Exception as error:
        record_failure(settings, entry, error)
        raise


with DAG(
    dag_id="colombia_impo_monthly_update",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"month": Param("2024-11", type="string"), "force": Param(False, type="boolean"),
            "master": Param("local[*]", type="string")},
    tags=["dsan6000"],
) as dag:
    previous = PythonOperator(task_id="find_new_months", python_callable=_find)
    for stage in STAGES:
        previous = PythonOperator(task_id=stage, python_callable=_stage,
                                  op_kwargs={"stage": stage, "previous": previous.output})
    PythonOperator(task_id="register_success", python_callable=_register,
                   op_kwargs={"previous": previous.output})
