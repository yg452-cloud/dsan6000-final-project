# EC2 pipeline demonstration

A's 156 cleaned monthly partitions must already exist under `CURATED_URI/imports_spark/`.
The full Airflow DAG computes B and trains C in the same output bucket; it does not repeat A.

Verified November 30, 2026 (UTC), using
`s3://dsan6000-ts1553/colombia-impo/curated/` and master `172.31.35.102`:

| Run ID | DAG | Result |
|---|---|---|
| `full_train_publish_20261129` | `colombia_impo_dashboard_pipeline` | All 10 tasks succeeded |
| `monthly_demo_2024_11` | `colombia_impo_monthly_update` | All 6 tasks succeeded |
| `monthly_repeat_2024_11` | `colombia_impo_monthly_update` | 5 tasks skipped; dashboard publication succeeded |

November has 314,750 cleaned and 4,227 review records. The repeat launched no
Spark application. Other source partitions, saved models and thresholds were
unchanged. Evidence: [full_pipeline_run.json](../results/incremental/full_pipeline_run.json).
The older `demo_reuse_c_20261129` entry was an abandoned reference-results attempt;
use the successful full-training run above when demonstrating the graph.

## Environments and services

The project uses `.venv`. Airflow 2.11.0 uses a separate `.venv-airflow` so its
dependency constraints do not replace the project's dependencies. Each DAG task
executes the project interpreter through `ExternalPythonOperator`.

For a new checkout, after installing the project requirements:

```bash
uv venv --python 3.12 .venv-airflow
uv pip install --python .venv-airflow/bin/python 'apache-airflow==2.11.0' \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt
bash scripts/start-demo.sh
```

On this master, `scripts/demo-env.sh` sources `~/spark-project-env.sh` (Java 17
and the node's IP), then unsets `SPARK_HOME` so that the driver always uses the
PySpark 3.5.7 in `.venv`. It assigns 3 GiB per executor with 2 cores per worker.
Change the master IP there and in the DAG defaults if moving the cluster.
The Spark master and both workers must be started separately after an EC2 reboot.
See [cluster startup and checks](SPARK_PIPELINE.md#start-the-existing-cluster-after-a-reboot).

For this already configured checkout, run `bash scripts/start-demo.sh` from the
project directory; there is no need to reinstall either environment.

## Opening the pages and troubleshooting

In the VS Code window connected to this EC2 master:

1. Open the **Ports** panel beside **Terminal**.
2. Select **Forward a Port**, enter `8501`, and repeat for `8082`.
3. Use **Open in Browser** on each row. Use the displayed **Local Address** if
   its local port differs from the remote port.

With matching local ports, the addresses are:

- Streamlit: `http://localhost:8501`
- Airflow: `http://localhost:8082`

Airflow's username/password are in `data/airflow/ui-credentials.json` (mode 600).
The services bind to loopback. Spark's master UI keeps port 8080.
Airflow uses SQLite/SequentialExecutor for this single-master demonstration;
run one pipeline per output prefix at a time.

Alternatively, run this in a terminal **on your own computer**, using the same
key and current public IP you use for SSH, and keep that terminal open:

```bash
ssh -i /path/to/your-key.pem -N -o ExitOnForwardFailure=yes \
  -L 8501:127.0.0.1:8501 -L 8082:127.0.0.1:8082 ubuntu@<MASTER_PUBLIC_IP>
```

The public IP can change after stopping and starting EC2. Forward to the master,
not a worker. Opening `http://<MASTER_PUBLIC_IP>:8501` directly does not reach a
service bound to `127.0.0.1`.

To check the services, run **on the EC2 master**:

```bash
curl -fsS http://127.0.0.1:8501/_stcore/health
curl -fsS http://127.0.0.1:8082/health | python3 -m json.tool
ss -ltnp '( sport = :8501 or sport = :8082 )'
```

Streamlit should return `ok`; Airflow's `metadatabase` and idle `scheduler`
should be `healthy`. If these checks succeed but the browser cannot connect,
check the local port forwarding. If they fail, run `bash scripts/start-demo.sh`
and inspect `data/airflow/streamlit.log`, `webserver.stderr`, and
`scheduler.stderr`. With SequentialExecutor, a long-running task can temporarily
delay the scheduler heartbeat; inspect task logs before restarting a working job.

## Full B/C/dashboard run

```bash
source scripts/demo-env.sh
airflow dags unpause colombia_impo_dashboard_pipeline
airflow dags trigger colombia_impo_dashboard_pipeline
```

The graph is:

```text
check_a_data → build_benchmarks → c_train → c_validation → c_holdout
  → c_calibrate → c_score → collect_c_results → publish_dashboard → verify_dashboard
```

C uses the existing model configuration: 2022 training, 2023 validation and
threshold calibration, 2024 holdout and review scoring. It saves both models,
predictions, thresholds and individual review records to the user's `CURATED_URI`.
The log-error metrics describe predictive performance; the review list is not a fraud finding.
Triggering this DAG reruns training and replaces the current models, prediction
partitions, thresholds and 2024 review list. For an ordinary monthly refresh,
use the monthly DAG below. Both DAGs are manual (`schedule=None`).

Small dashboard tables are uploaded under `dashboard/releases/<release_id>/`.
The `dashboard/current.json` pointer is updated only after checks pass. The
default Streamlit source, **Published dashboard tables**, reads that release;
individual review records are read from `review_list/`. **Repository snapshot**
is an explicit offline alternative. The Home page identifies the output location
and whether C was trained or reference results were reused.

## Monthly update

After the full run has published C's model and thresholds:

```bash
source scripts/demo-env.sh
airflow dags unpause colombia_impo_monthly_update
airflow dags trigger colombia_impo_monthly_update \
  --conf '{"month":"2024-11","master":"spark://172.31.35.102:7077","driver_memory":"3g","force":false}'
```

Its graph is:

```text
find_new_months → clean_month → refresh_benchmarks → score_month
  → register_success → publish_dashboard
```

This DAG replaces only the chosen source month, refreshes B's Parquet tables,
scores that month with the frozen C model, records success and publishes an updated
dashboard release. A repeat with the same source URI and ETag skips the Spark work;
the small dashboard publication still runs, allowing a failed publication to be
retried without reprocessing data. It does not retrain C. The default **Published
dashboard tables** source follows the new release; C evaluation metrics remain
those from the models' last training/evaluation run.

The monthly CLI performs the data update and registry steps, but does not publish
the dashboard release. Use Airflow for the complete update-to-dashboard workflow.
The release publisher currently expects the full 2012–2024 benchmark coverage,
all 12 months of 2024 review summaries, and the evaluation CSVs from the full run.
For a partial-history demo, use the CLI and select **Live S3 tables** in Streamlit.
The study-year limits are 2012–2024; supporting 2025 or later requires changing
the study scope and publication checks.

If a Spark task fails, inspect its log and fix the cause before retrying. If only
publication fails after registration succeeded, clear the failed publication
task or trigger the same month again: publication runs after a successful skip.
After model/rule changes, update `rule_version`, calibrate matching thresholds,
and use `force=true` for previously processed months. Skip detection uses URI and
ETag, so it does not automatically invalidate a success when rules change.

## Outputs and evidence

| Artifact | Location under `CURATED_URI` |
|---|---|
| A cleaned records | `imports_spark/year=/month=/` |
| B's four benchmark tables | `benchmark/` |
| Baseline and logistics PipelineModels | `models/baseline/`, `models/logistics/` |
| C validation/holdout predictions | `predictions/model=/year=/` |
| Frozen thresholds | `review/thresholds/` |
| Individual review records | `review_list/year=/month=/` |
| Monthly processing events | `registry/` |
| Validated small tables and manifests | `dashboard/releases/<release_id>/` |
| Reader pointer | `dashboard/current.json` |
| This B/C/D run's audit copies | `audit/full-bcd-20261129/` |

Logs, database and service PID files are in `data/airflow/`. Spark event logs are
in `data/airflow/spark-events/`. Publication evidence is in `results/incremental/`.
Neither virtual environments, local credentials nor Airflow's database enter Git.
The services and EC2 nodes were left running after the verified demonstration;
the recorded Spark end time is not an EC2 stop time. No automatic shutdown is
configured. Starting Streamlit/Airflow does not start Spark or rerun the data jobs.
