"""Build B, train/evaluate C and publish a complete Streamlit release."""
from datetime import datetime, timezone
import os
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import ExternalPythonOperator

PROJECT_PYTHON = os.environ.get("PROJECT_PYTHON", str(Path(__file__).resolve().parents[1] / ".venv/bin/python"))


def check_a():
    from colombia_impo.incremental.demo import check_inputs
    return check_inputs()


def build_b(master, driver_memory):
    from colombia_impo.incremental.demo import run_benchmarks
    return run_benchmarks(master, driver_memory)


def run_c(stage, master, driver_memory):
    from colombia_impo.incremental.demo import run_c_stage
    return run_c_stage(stage, master, driver_memory)


def collect_c():
    from colombia_impo.incremental.demo import trained_results
    return trained_results()


def publish(benchmarks, reference):
    from colombia_impo.incremental.demo import publish_results
    return publish_results(benchmarks, reference)


def verify(manifest):
    from colombia_impo.incremental.demo import verify_release
    return verify_release(manifest)


with DAG(
    "colombia_impo_dashboard_pipeline", start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule=None, catchup=False, max_active_runs=1, render_template_as_native_obj=True,
    params={"master": Param("spark://172.31.35.102:7077", type="string"),
            "driver_memory": Param("3g", type="string")},
    tags=["dsan6000", "dashboard", "train-c"],
) as dag:
    options = dict(python=PROJECT_PYTHON, expect_airflow=False, retries=0)
    checked = ExternalPythonOperator(task_id="check_a_data", python_callable=check_a, **options)
    benchmarks = ExternalPythonOperator(task_id="build_benchmarks", python_callable=build_b,
        op_kwargs={"master": "{{ params.master }}", "driver_memory": "{{ params.driver_memory }}"}, **options)
    previous = benchmarks
    for stage in ("train", "validation", "holdout", "calibrate", "score"):
        current = ExternalPythonOperator(task_id="c_" + stage, python_callable=run_c,
            op_kwargs={"stage": stage, "master": "{{ params.master }}",
                       "driver_memory": "{{ params.driver_memory }}"}, **options)
        previous >> current
        previous = current
    reference = ExternalPythonOperator(task_id="collect_c_results", python_callable=collect_c, **options)
    previous >> reference
    published = ExternalPythonOperator(task_id="publish_dashboard", python_callable=publish,
        op_kwargs={"benchmarks": benchmarks.output, "reference": reference.output}, **options)
    checked >> benchmarks
    reference >> published
    ExternalPythonOperator(task_id="verify_dashboard", python_callable=verify,
        op_kwargs={"manifest": published.output}, **options)
