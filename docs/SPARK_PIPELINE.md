# Running the Spark Pipeline

**Purpose:** how the PySpark ingest works and how to run it locally or on the EC2 cluster.

PySpark implementation of proposal steps 1–3:

1. `build_manifest.py` lists the monthly import CSVs in the course bucket and fixes one file per month for 2012–2024 (`results/pipeline/impo_manifest.csv`).
2. `ingest_spark.py` reads those CSVs from S3, normalises headers, encodings and number formats, and writes year/month-partitioned Parquet to `<CURATED_URI>imports_spark/`. It then counts rows and FOB per month from the written Parquet (`results/pipeline/ingest_spark_log.csv`).

## Run locally

```bash
.venv/bin/python -m colombia_impo.pipeline.build_manifest     # once: fix the list of monthly CSVs
.venv/bin/python -m colombia_impo.pipeline.ingest_spark       # local[*]; add --months 2024-01 to test one month
```

Requires Java 8, 11 or 17 for PySpark 3.5. The first run downloads `hadoop-aws` from Maven. A full local run (156 months, about 41.5 million rows) took about 11 minutes with `--driver-memory 6g` (the default).

## Run on the EC2 Spark cluster

1. On the master node, clone the repository and install dependencies. The `pyspark` version must match the Spark version installed on the cluster; change it in `requirements.txt` if needed.

   ```bash
   git clone https://github.com/yg452-cloud/dsan6000-final-project.git && cd dsan6000-final-project
   python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && .venv/bin/pip install -e .
   cp .env.example .env    # set CURATED_URI to your bucket
   ```

2. AWS credentials: if the instances run with the Learner Lab `LabRole` instance profile, nothing else is needed. Otherwise paste the Learner Lab credentials into `~/.aws/credentials` on the master node; the job forwards them to the executors.

3. Start the job against the standalone master, keeping the event log as evidence for the Spark usage report:

   ```bash
   mkdir -p /tmp/spark-events
   .venv/bin/python -m colombia_impo.pipeline.ingest_spark \
     --master spark://<master-private-ip>:7077 \
     --event-log-dir file:///tmp/spark-events
   ```

4. Evidence to capture while it runs: the master UI (port 8080) showing the workers, and the application UI (port 4040) Executors tab showing tasks on more than one worker. Keep `results/pipeline/ingest_spark_log.csv` and the event log file.

## Known issues handled in the code

- Passing many `s3a://` paths to one `spark.read` makes Spark check them from parallel threads, which fails with `TemporaryAWSCredentialsProvider has no credentials` under Learner Lab session credentials. Each file is therefore read in its own call and the frames are unioned; scanning and writing are still distributed.
- In local mode the driver runs every task, so the default 1 GB heap runs out while writing Parquet. `--driver-memory` (default `6g`) sets it.

## Outputs

| Output | Location |
|---|---|
| File manifest | `results/pipeline/impo_manifest.csv` |
| Partitioned Parquet | `<CURATED_URI>imports_spark/year=YYYY/month=MM/` |
| Rows and FOB per month | `results/pipeline/ingest_spark_log.csv` |
