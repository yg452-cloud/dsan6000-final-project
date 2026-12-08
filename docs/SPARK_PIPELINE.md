# Running the Spark Pipeline

**Purpose:** how the PySpark ingest works and how to run it locally or on the EC2 cluster.

PySpark implementation of proposal steps 1–3.

1. `build_manifest.py` lists the monthly import CSVs in the course bucket and fixes one file per month for 2012–2024 (`results/pipeline/impo_manifest.csv`).
2. `ingest_spark.py` reads those CSVs from S3, normalises headers and numbers, adds the quality flags, and writes year/month-partitioned Parquet to `<CURATED_URI>imports_spark/`. It then counts rows and FOB per month from the written Parquet.
3. `quality_report.py` counts flags by source month and writes the flagged records. `reconcile.py` reads the raw CSVs in permissive mode, counts malformed rows, and reports the original differences from Parquet. It also checks the monthly totals of well-formed records against the Parquet. A missing month or an unexplained count or FOB difference yields exit code 2.

## Run locally

```bash
python -m colombia_impo.pipeline.build_manifest
python -m colombia_impo.pipeline.ingest_spark
```

Activate the project's `.venv` first and select Java 17. This project pins
PySpark 3.5.7. The first Spark run resolves `hadoop-aws` from Maven. Use
`ingest_spark --months 2024-01` followed by `reconcile --months 2024-01` with a
separate writable `CURATED_URI` for a one-month smoke test. The ingest and
reconciliation CSVs describe the months selected in the last run.

## Start the existing cluster after a reboot

The verified cluster has master `172.31.35.102` and workers `172.31.39.132` and
`172.31.45.10`. All use Spark 3.5.7 and Java 17. Each node already has
`~/spark-project-env.sh`; source it in a new shell. Reinstallation is unnecessary
when these versions already match. Check on **each node**:

```bash
source "$HOME/spark-project-env.sh"
java -version
"$SPARK_HOME/bin/spark-submit" --version
```

This project's PySpark 3.5.7 driver needs a Spark 3.5.7 master and workers. If
`spark-submit` reports another version (for example, after `~/spark-project-env.sh`
was switched for other coursework), change that file's `SPARK_HOME` line back to
`$HOME/spark-3.5.7-bin-hadoop3` before starting the node.

On the **master**, if its Spark master process is stopped:

```bash
source "$HOME/spark-project-env.sh"
"$SPARK_HOME/sbin/start-master.sh" --host "$SPARK_LOCAL_IP" --port 7077 --webui-port 8080
```

On **each worker**, if its worker process is stopped:

```bash
source "$HOME/spark-project-env.sh"
"$SPARK_HOME/sbin/start-worker.sh" spark://172.31.35.102:7077 \
  --host "$SPARK_LOCAL_IP" --cores 2 --memory 4G
```

`--memory 4G` is the worker's advertised Spark allocation limit. The demonstrated
applications request a 3 GiB executor heap and two cores on each worker, leaving
room within that limit. The Python project environment is `.venv` on the master;
Airflow has its separate `.venv-airflow`.

Check the master and worker registration on the master:

```bash
source "$HOME/spark-project-env.sh"
jps
curl -fsS "http://${SPARK_LOCAL_IP}:8080/json/" | python3 -m json.tool
source .venv/bin/activate
python -c 'import pyspark; print(pyspark.__version__)'
```

The master JSON should show both workers as `ALIVE`. A master UI bound to the
private IP may not answer at `127.0.0.1:8080`; use the address above. For worker
registration failures, inspect `$SPARK_HOME/logs/`, the configured private IPs,
and communication between the nodes. For Streamlit/Airflow access and forwarding,
use [DEMO.md](DEMO.md#opening-the-pages-and-troubleshooting).

## Run on the EC2 Spark cluster

1. From the project repository on the master, activate the project environment
   and the verified cluster settings. Set `CURATED_URI` in `.env` to your own
   writable S3 prefix. The current run uses
   `s3://dsan6000-ts1553/colombia-impo/curated/`.

   ```bash
   source scripts/demo-env.sh
   source .venv/bin/activate   # after demo-env.sh, which puts .venv-airflow first on PATH
   ```

2. The driver resolves credentials through the normal AWS chain. Use the Learner Lab instance profile where available, or set the current session credentials in `~/.aws/credentials` on the master.

3. Run the full ingest only when building or replacing A's data. The verified
   A output already exists; B/C/D can reuse it. Enable event logging and use the
   master's private address in `master`.

   ```bash
   master='spark://<master-private-ip>:7077'
   events="$(mktemp -d /tmp/colombia-impo-events.XXXXXX)"
   python -m colombia_impo.pipeline.ingest_spark \
     --master "$master" --driver-memory 3g \
     --event-log-dir "file://${events}"
   ```

4. While the job is running, capture the master UI (port 8080) and the application UI's Executors tab (typically port 4040) through SSH port forwarding. Capture the completed task counts on distinct worker hosts. After the job finishes, keep its event log on the master and generate the summary CSVs.

   ```bash
   python -m colombia_impo.pipeline.spark_evidence --event-log "$(find "$events" -maxdepth 1 -type f -name 'app-*' -print -quit)"
   python -m colombia_impo.pipeline.quality_report --master "$master" --driver-memory 3g
   python -m colombia_impo.pipeline.reconcile --master "$master" --driver-memory 3g
   python -m colombia_impo.pipeline.storage_benchmark --master "$master" --driver-memory 3g --months 2024-01 2024-02 2024-03
   ```

5. Add the Spark application ID, cluster resources, timestamps, and shutdown status to `CLOUD_USAGE_LOG.md`. For distributed-run evidence, check that at least two distinct worker hosts have successful tasks.

## Modeling and review on the cluster (owner C)

These steps read `imports_spark/` and the saved models from `CURATED_URI`, so they only need the
master environment from step 1 above. Run them in order from the project directory on the master:

```bash
master='spark://<master-private-ip>:7077'
events="$(mktemp -d /tmp/colombia-impo-events.XXXXXX)"
python -m colombia_impo.modeling.train --master "$master" --driver-memory 3g --event-log-dir "file://${events}"
python -m colombia_impo.modeling.evaluate --split validation --master "$master" --driver-memory 3g --event-log-dir "file://${events}"
python -m colombia_impo.modeling.evaluate --split holdout --master "$master" --driver-memory 3g --event-log-dir "file://${events}"
python -m colombia_impo.review.calibrate --master "$master" --driver-memory 3g --event-log-dir "file://${events}"
python -m colombia_impo.review.score --year 2024 --master "$master" --driver-memory 3g --event-log-dir "file://${events}"
```

`calibrate` needs the validation predictions, and `score` needs the thresholds, so rerun both
after retraining. Change `rule_version` in `configs/review.yaml` whenever the model or a review
setting changes; `score` refuses thresholds with a different version. `score --months 2024-11`
rewrites only that month's review list. The verified full Airflow run on
November 29–30 trained these models in the current bucket. For that complete
B/C/publication workflow, follow [DEMO.md](DEMO.md). Application IDs, timings and
actual worker task counts are in
`results/incremental/full_pipeline_run.json` and `results/incremental/spark_evidence/`.

## Reading the results

- Quality counts use the source partition month. Flags can overlap. The Parquet output keeps all flagged records by default, with one row per true reason and the original `source_file`.
- Reconciliation uses the same numeric conversion on both sources. The permissive raw read identifies malformed records and reports their count and parsed FOB separately. `rows_diff` is Parquet rows minus raw rows and `is_match` records whether the unadjusted totals agree. `is_reconciled` checks that the Parquet matches the well-formed rows and their FOB totals within a relative tolerance of `1e-9`.
- The storage benchmark times the same annual freight-burden aggregation for both formats after assembling their DataFrames. The selected months and output row counts are recorded along with Spark task input bytes. Task metrics exclude driver-side listing and header reads. Use the values as measurements for that run.

## Known issues handled in the code

- Passing many `s3a://` paths to one `spark.read` makes Spark check them from parallel threads, which fails with `TemporaryAWSCredentialsProvider has no credentials` under Learner Lab session credentials. Each file is therefore read in its own call and the frames are unioned; scanning and writing are still distributed.
- In local mode the driver runs every task. Most stage CLIs default to a 6 GiB
  driver heap; the verified cluster commands explicitly use `--driver-memory 3g`.
  The monthly Airflow DAG also takes `driver_memory`; the standalone monthly CLI
  currently uses the Spark helper's default and has no driver-memory option.

## Outputs

| Output | Location |
|---|---|
| File manifest | `results/pipeline/impo_manifest.csv` |
| Partitioned Parquet | `<CURATED_URI>imports_spark/year=YYYY/month=MM/` |
| Rows and FOB per month | `results/pipeline/ingest_spark_log.csv` |
| Quality counts and flagged records | `results/pipeline/quality_by_month.csv` and `<CURATED_URI>quality/flagged_records/` |
| CSV–Parquet reconciliation | `results/pipeline/reconciliation.csv` |
| Executor task and failure counts | `results/pipeline/executor_evidence.csv` |
| CSV–Parquet query time and input bytes | `results/pipeline/storage_benchmark.csv` |
| Baseline and logistics models | `<CURATED_URI>models/baseline/`, `<CURATED_URI>models/logistics/` |
| Predictions and error tables | `<CURATED_URI>predictions/model=/year=/` and `results/modeling/errors_<split>_<group>.csv` |
| Review thresholds | `<CURATED_URI>review/thresholds/` and `results/review/thresholds.csv` |
| Review list and monthly summary | `<CURATED_URI>review_list/year=/month=/` and `results/review/review_summary_<months>.csv` |
| Latest B/C/D executor evidence | `results/incremental/spark_evidence/` |
| Historical C executor evidence | `results/modeling/spark_evidence/`, `results/review/spark_evidence/` |
| Current A and B/C/D audit summaries | `results/pipeline/full_clean_run.json`, `results/incremental/full_pipeline_run.json` |
