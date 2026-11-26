# Colombia Import Logistics Costs (DSAN 6000 Final Project)

Raw data lives in the course S3 bucket; a PySpark pipeline writes cleaned Parquet to each member's own bucket. This repository holds code, small result tables and the report, never raw data or credentials.

## Setup

1. Install:

   ```bash
   uv venv .venv
   uv pip install --python .venv/bin/python -r requirements.txt
   uv pip install --python .venv/bin/python -e .
   ```

2. AWS credentials: paste the Learner Lab "AWS CLI" lines under `[default]` in `~/.aws/credentials` (they expire after a few hours).

3. S3 paths: `cp .env.example .env`, then set `CURATED_URI` to a bucket you can write to.

## Layout and owners

| Path | Owner | Proposal step |
|---|---|---|
| `src/colombia_impo/common/` | A (shared) | settings, Spark session, table locations, eligible sample |
| `src/colombia_impo/pipeline/` | A | 1-3 manifest, cleaning, quality, reconciliation, Spark evidence |
| `src/colombia_impo/benchmark/` | B | 4 cost benchmarks |
| `src/colombia_impo/modeling/` | C | 5-6 prediction and out-of-time evaluation |
| `src/colombia_impo/review/` | C with B | 7 review scoring |
| `src/colombia_impo/incremental/`, `dags/` | D | 8 incremental update, Airflow |
| `app/` | D | Streamlit query prototype |
| `report/` | all | Quarto final report |
| `configs/` | stage owners | tunable parameters (`rule_version` in `review.yaml`) |
| `docs/` | A | interfaces, data dictionary, cloud usage log, cluster how-to |
| `results/` | stage owners | small CSV outputs read by the report |
| `eda/` | — | submitted EDA progress report (frozen) |

Each stub function raises `NotImplementedError("<owner>: <name>")`; its test file is skipped until the owner removes the `pytestmark` line.

## Run the pipeline

```bash
.venv/bin/python -m colombia_impo.pipeline.build_manifest      # 1 file manifest
.venv/bin/python -m colombia_impo.pipeline.ingest_spark        # 2-3 cleaned Parquet
.venv/bin/python -m colombia_impo.benchmark.build_benchmarks   # 4 benchmarks
.venv/bin/python -m colombia_impo.modeling.train               # 5 models
.venv/bin/python -m colombia_impo.modeling.evaluate --split validation   # 6 evaluation
.venv/bin/python -m colombia_impo.review.calibrate             # 7 thresholds
.venv/bin/python -m colombia_impo.review.score --months 2024-11          # 7 review list
.venv/bin/python -m colombia_impo.incremental.update_month --month 2024-11  # 8 one-month update
streamlit run app/Home.py                                      # query prototype
```

On the EC2 cluster add `--master spark://<master-private-ip>:7077`; see `docs/spark_pipeline.md`.

## Tests

```bash
.venv/bin/python -m pytest          # tests/
.venv/bin/python -m pytest eda      # EDA tests
```
