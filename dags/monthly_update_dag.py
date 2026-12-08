"""Manually trigger one monthly update. XCom carries registry metadata and row counts."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import ExternalPythonOperator

STAGES = ("clean_month", "refresh_benchmarks", "score_month")
PROJECT_PYTHON = os.environ.get("PROJECT_PYTHON", str(Path(__file__).resolve().parents[1] / ".venv/bin/python"))


def _find(params, **_):
    import sys
    from dataclasses import asdict
    from colombia_impo.common.config import load_settings
    from colombia_impo.incremental.update_month import begin_month, parse_month
    year, month = parse_month(params["month"])
    entry = begin_month(load_settings(), year, month, params["force"])
    if entry.status == "success":
        print(f"{params['month']}: the latest run already succeeded for this source version")
        sys.exit(99)
    return asdict(entry)


def _stage(stage, previous, params, **_):
    from dataclasses import asdict
    from colombia_impo.common.config import PROJECT_ROOT, load_settings
    from colombia_impo.common.spark_session import build_spark
    from colombia_impo.incremental.registry import RegistryEntry
    from colombia_impo.incremental.update_month import record_failure, run_stage
    settings, entry = load_settings(), RegistryEntry(**previous)
    events = PROJECT_ROOT / "data/airflow/spark-events"
    events.mkdir(parents=True, exist_ok=True)
    try:
        with build_spark(f"colombia-impo-{stage}", params["master"], settings.aws_region,
                         event_log_dir=events.as_uri(), driver_memory=params["driver_memory"]) as spark:
            result = run_stage(stage, spark, settings, entry)
        return asdict(result)
    except Exception as error:
        record_failure(settings, entry, error)
        raise


def _register(previous, **_):
    from dataclasses import asdict
    from colombia_impo.common.config import load_settings
    from colombia_impo.incremental.registry import RegistryEntry
    from colombia_impo.incremental.update_month import finish_month, record_failure
    settings, entry = load_settings(), RegistryEntry(**previous)
    try:
        return asdict(finish_month(settings, entry))
    except Exception as error:
        record_failure(settings, entry, error)
        raise


def _publish():
    from colombia_impo.incremental.demo import publish_monthly_results
    return publish_monthly_results()


with DAG(
    dag_id="colombia_impo_monthly_update",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    params={"month": Param("2024-11", type="string"), "force": Param(False, type="boolean"),
            "master": Param("spark://172.31.35.102:7077", type="string"),
            "driver_memory": Param("3g", type="string")},
    tags=["dsan6000"],
) as dag:
    options = dict(python=PROJECT_PYTHON, expect_airflow=False, skip_on_exit_code=99)
    parameters = {"month": "{{ params.month }}", "force": "{{ params.force }}",
                  "master": "{{ params.master }}", "driver_memory": "{{ params.driver_memory }}"}
    previous = ExternalPythonOperator(task_id="find_new_months", python_callable=_find,
                                      op_kwargs={"params": parameters}, **options)
    for stage in STAGES:
        previous = ExternalPythonOperator(task_id=stage, python_callable=_stage,
                                  op_kwargs={"stage": stage, "previous": previous.output, "params": parameters}, **options)
    registered = ExternalPythonOperator(task_id="register_success", python_callable=_register,
                   op_kwargs={"previous": previous.output}, **options)
    # Publish even when the source was already processed, so a failed publication
    # can be retried without rewriting the source month or retraining models.
    registered >> ExternalPythonOperator(task_id="publish_dashboard", python_callable=_publish,
                                         trigger_rule="none_failed", **options)
