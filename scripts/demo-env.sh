#!/usr/bin/env bash
# Source this file before running Airflow or the dashboard.
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -f "$HOME/spark-project-env.sh" ]; then
  source "$HOME/spark-project-env.sh"
fi
export PROJECT_PYTHON="$PROJECT_ROOT/.venv/bin/python"
export PATH="$PROJECT_ROOT/.venv-airflow/bin:$PATH"
export PYSPARK_DRIVER_PYTHON="$PROJECT_PYTHON"
export PYSPARK_SUBMIT_ARGS='--executor-memory 3g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=172.31.35.102 --conf spark.ui.showConsoleProgress=false pyspark-shell'
export AIRFLOW_HOME="$PROJECT_ROOT/data/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1
export AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8082
export AIRFLOW__WEBSERVER__BASE_URL=http://localhost:8082
export AIRFLOW__WEBSERVER__WORKERS=1
export AIRFLOW__SCHEDULER__PARSING_PROCESSES=1
export DASHBOARD_SOURCE=published
