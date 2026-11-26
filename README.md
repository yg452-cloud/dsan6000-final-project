# Colombia Import Logistics Costs (DSAN 6000 Final Project)

Raw data lives in the course S3 bucket, and cleaned Parquet is written to each person's own S3 bucket by a PySpark job. This repository holds only code, figures and reports, no data.

| Folder | Content |
|---|---|
| `pipeline/` | PySpark pipeline: S3 file manifest and CSV-to-Parquet cleaning (see `pipeline/README.md`) |
| `eda/` | Exploratory data analysis scripts, figures and report |

## Setup

1. Install dependencies:

   ```bash
   uv venv .venv && uv pip install --python .venv/bin/python -r requirements.txt
   ```

2. Configure AWS credentials: paste the three lines from Learner Lab "AWS Details → AWS CLI" under the `[default]` section of `~/.aws/credentials`. The credentials expire after a few hours; paste fresh ones when they do. Never commit credentials to the repository.

3. Configure S3 paths:

   ```bash
   cp .env.example .env
   ```

   Change `CURATED_URI` in `.env` to a bucket you can write to, for example `s3://<your-bucket>/colombia-impo/curated/`. Leave `RAW_URI` as is.

## Run the pipeline

```bash
.venv/bin/python pipeline/build_manifest.py   # Step 1: list the monthly CSVs on S3 and fix the file manifest
.venv/bin/python pipeline/ingest_spark.py     # Steps 2-3: clean and write year=/month= partitioned Parquet
```

See `pipeline/README.md` for running on the EC2 Spark cluster.
