# Colombia Import Logistics Costs (DSAN 6000 Final Project)

Raw customs CSVs live in the course S3 bucket. A PySpark pipeline cleans them into partitioned Parquet in each member's own bucket. Everything after that reads the Parquet. This repo holds code, small result tables and the report, never raw data or credentials.

## Structure

```
configs/            tunable parameters (YAML), one file per stage
src/colombia_impo/
  common/           shared settings, Spark session, table paths, sample definition
  pipeline/         raw CSV -> clean Parquet, quality checks, Spark evidence
  benchmark/        freight-burden benchmarks (RQ1)
  modeling/         baseline vs logistics models, out-of-time evaluation (RQ2)
  review/           thresholds and the cost review list (RQ3)
  incremental/      one-month update and processing registry
dags/               Airflow DAG for the monthly update
app/                Streamlit query prototype (reads summary tables only)
report/             Quarto final report
tests/              mirrors src/; stub tests are skipped until filled in
docs/               interfaces, data dictionary, cloud usage log, cluster how-to
results/            small CSV outputs used by the report and app
eda/                submitted EDA progress report (frozen)
```

Data flow: `pipeline` writes `imports_spark/` → `benchmark` and `modeling` read it → `review` uses the models → `app` and `report` read the outputs. `incremental` reruns these steps for one new month. Table locations are defined once in `common/tables.py`.

## Who does what

| Member | Files | Work |
|---|---|---|
| A | `common/`, `pipeline/`, `docs/` | Manifest, partitioned ingest, quality flags, reconciliation, storage comparison and Spark cluster evidence |
| B | `benchmark/`, `configs/benchmark.yaml` | Burden metrics, trends, group comparisons, fixed-basket index |
| C | `modeling/`, `review/`, `configs/modeling.yaml`, `configs/review.yaml` | Features, two models, evaluation; review thresholds and scoring (with B) |
| D | `incremental/`, `dags/`, `app/` | Registry, one-month update, Airflow DAG, Streamlit app |
| All | `report/` | Each writes the report section for their part |

Every stub function already has its final name and a docstring; it raises `NotImplementedError("<owner>: <name>")` until written. To start, open your files, fill in the function bodies, and delete the `pytestmark` skip line in the matching test file.

## Setup

```bash
source /home/ubuntu/.venvs/dsan6000/bin/activate
uv pip install --python "$(command -v python)" -r requirements.txt
uv pip install --python "$(command -v python)" -e .
```

Create `.env` from `.env.example` and set `CURATED_URI` to a bucket you can write to. On EC2 use the Learner Lab instance profile if available. The AWS credential chain also supports the session credentials in `~/.aws/credentials`.

## Run

```bash
python -m colombia_impo.pipeline.ingest_spark        # A
python -m colombia_impo.pipeline.quality_report      # A
python -m colombia_impo.pipeline.reconcile           # A
python -m colombia_impo.benchmark.build_benchmarks   # B
python -m colombia_impo.modeling.train               # C
python -m colombia_impo.review.score --months 2024-11            # C
python -m colombia_impo.incremental.update_month --month 2024-11 # D
streamlit run app/Home.py                                      # D
python -m pytest                                              # tests
```

On the EC2 cluster add `--master spark://<master-private-ip>:7077` (see `docs/SPARK_PIPELINE.md`).

Render the report with `quarto render report` from an environment with Jupyter installed. The Data and Pipeline section reads the small CSVs in `results/pipeline/`.
