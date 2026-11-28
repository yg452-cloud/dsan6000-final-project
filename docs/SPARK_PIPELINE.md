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

Activate the shared DSAN 6000 environment first. PySpark 3.5 requires Java 8, 11 or 17. The first run downloads `hadoop-aws` from Maven. Use `ingest_spark --months 2024-01` followed by `reconcile --months 2024-01` with a separate writable `CURATED_URI` for a one-month smoke test. The ingest and reconciliation CSVs describe the months selected in the last run.

## Run on the EC2 Spark cluster

1. From the project repository on the master, activate the shared course Python environment. Use Spark 3.5.7 on the master and every worker, and select Java 17. The package directory below lets the project use the shared course interpreter on a host that also runs HW07 with PySpark 4.3.0. Set `CURATED_URI` in `.env` to your own writable S3 prefix.

   ```bash
   source /home/ubuntu/.venvs/dsan6000/bin/activate
   runtime="$HOME/.local/share/dsan6000/spark-3.5.7"
   uv pip install --python "$(command -v python)" --target "$runtime" pyspark==3.5.7
   uv pip install --python "$(command -v python)" boto3 pandas pyyaml
   export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
   export SPARK_HOME="$runtime/pyspark"
   export PYTHONPATH="$runtime:$PWD/src${PYTHONPATH:+:$PYTHONPATH}"
   ```

2. The driver resolves credentials through the normal AWS chain. Use the Learner Lab instance profile where available, or set the current session credentials in `~/.aws/credentials` on the master.

3. Run the full ingest with event logging enabled. Use the master's private address in `master`.

   ```bash
   master='spark://<master-private-ip>:7077'
   events="$(mktemp -d /tmp/colombia-impo-events.XXXXXX)"
   python -m colombia_impo.pipeline.ingest_spark \
     --master "$master" \
     --event-log-dir "file://${events}"
   ```

4. While the job is running, capture the master UI (port 8080) and the application UI's Executors tab (typically port 4040) through SSH port forwarding. Capture the completed task counts on distinct worker hosts. After the job finishes, keep its event log on the master and generate the summary CSVs.

   ```bash
   python -m colombia_impo.pipeline.spark_evidence --event-log "$(find "$events" -maxdepth 1 -type f -name 'app-*' -print -quit)"
   python -m colombia_impo.pipeline.quality_report --master "$master"
   python -m colombia_impo.pipeline.reconcile --master "$master"
   python -m colombia_impo.pipeline.storage_benchmark --master "$master" --months 2024-01 2024-02 2024-03
   ```

5. Add the Spark application ID, cluster resources, timestamps, and shutdown status to `CLOUD_USAGE_LOG.md`. For distributed-run evidence, check that at least two distinct worker hosts have successful tasks.

## Modeling and review on the cluster (owner C)

These steps read `imports_spark/` and the saved models from `CURATED_URI`, so they only need the
master environment from step 1 above. Run them in order from the project directory on the master:

```bash
master='spark://<master-private-ip>:7077'
events="$(mktemp -d /tmp/colombia-impo-events.XXXXXX)"
python -m colombia_impo.modeling.train --master "$master" --event-log-dir "file://${events}"
python -m colombia_impo.modeling.evaluate --split validation --master "$master" --event-log-dir "file://${events}"
python -m colombia_impo.modeling.evaluate --split holdout --master "$master" --event-log-dir "file://${events}"
python -m colombia_impo.review.calibrate --master "$master" --event-log-dir "file://${events}"
python -m colombia_impo.review.score --year 2024 --master "$master" --event-log-dir "file://${events}"
```

`calibrate` needs the validation predictions, and `score` needs the thresholds, so rerun both
after retraining. Change `rule_version` in `configs/review.yaml` whenever the model or a review
setting changes; `score` refuses thresholds with a different version. `score --months 2024-11`
rewrites only that month's review list. The 2026-11-28 run took about 2–7 minutes per step on two
t3.large workers; see `CLOUD_USAGE_LOG.md`.

## Reading the results

- Quality counts use the source partition month. Flags can overlap. The Parquet output keeps all flagged records by default, with one row per true reason and the original `source_file`.
- Reconciliation uses the same numeric conversion on both sources. The permissive raw read identifies malformed records and reports their count and parsed FOB separately. `rows_diff` is Parquet rows minus raw rows and `is_match` records whether the unadjusted totals agree. `is_reconciled` checks that the Parquet matches the well-formed rows and their FOB totals within a relative tolerance of `1e-9`.
- The storage benchmark times the same annual freight-burden aggregation for both formats after assembling their DataFrames. The selected months and output row counts are recorded along with Spark task input bytes. Task metrics exclude driver-side listing and header reads. Use the values as measurements for that run.

## Known issues handled in the code

- Passing many `s3a://` paths to one `spark.read` makes Spark check them from parallel threads, which fails with `TemporaryAWSCredentialsProvider has no credentials` under Learner Lab session credentials. Each file is therefore read in its own call and the frames are unioned; scanning and writing are still distributed.
- In local mode the driver runs every task, so the default 1 GB heap runs out while writing Parquet. `--driver-memory` (default `6g`) sets it.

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
| Executor task counts for C's runs | `results/modeling/spark_evidence/`, `results/review/spark_evidence/` |
