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


## Part B cost benchmarks

Run the benchmarks against A's curated Parquet, not the course raw CSV prefix.
Set `CURATED_URI` to your writable analysis prefix. By default the command reads
its `imports_spark/` table. To reuse A's readable table in a different bucket,
pass `--input s3://<A-bucket>/<prefix>/imports_spark/`; the four `benchmark/`
outputs still go to your own `CURATED_URI`. No EC2 resources are created by
this command.

```bash
python -m colombia_impo.benchmark.build_benchmarks --master spark://<master-private-ip>:7077
```

The entry point writes `trend_monthly.csv`, `trend_annual.csv`, `group_burden.csv`
and `fixed_basket.csv` to `results/benchmark/`, as well as the corresponding S3
tables. The report reads these small CSVs. D can call `build_all(imports)` to
obtain the same four lazy DataFrames without starting a session or writing files.

Group comparisons pool the eligible study period, retain null category groups,
and mark support below `min_group_records` as sparse. FOB shares are fractions
within each grouping level; do not sum shares across different levels. The record
burden median uses Spark `percentile_approx` with accuracy 10000; its rank-error
parameter is 1/10000, not a bound on relative value error. This observed quantile
does not interpolate the two middle values in even samples. All sums and burden
ratios remain exact aggregations. When
reading the CSV copies, specify string dtypes for grouping codes to preserve
leading zeros; the S3 Parquet tables already retain those types.

The fixed basket uses the configured base year's HS2 × mode FOB shares. If a
base group is absent in another year, the index renormalizes the weights of the
remaining groups and reports their original sum as `covered_weight`. A year with
no overlap has a null index and zero coverage. A missing base year stops the CLI
before any output is written. Changing coverage and within-group composition
limit interpretation: this is a sensitivity check, not a causal price index.

## Part D monthly update and dashboard

The dashboard can run immediately with B's published benchmarks and C's monthly review summary from this checkout.
Select **Repository snapshot** in the sidebar or start it in that mode.

```bash
DASHBOARD_SOURCE=snapshot streamlit run app/Home.py
python -m pytest -q tests/incremental
```

The default **Live S3 tables** source queries the Parquet tables under `CURATED_URI`
with DuckDB and the AWS credential chain. DuckDB needs its `httpfs` and `aws`
extensions for S3. Each query is cached for 60 seconds. **Refresh data** clears
the cache immediately. The Review List snapshot shows monthly counts and freight totals by fallback level from C's
2024 cluster run. Live mode reads individual declarations and supports transport-mode filtering.

For the November arrival demo, use a fresh writable prefix in `.env`. Seed it
with A's history through October and C's published frozen model and threshold Parquet. With `A_CURATED`, `C_CURATED` and `CURATED_URI` exported
as S3 prefixes ending in a slash, the following commands prepare that prefix.

```bash
aws s3 sync "${A_CURATED}imports_spark/" "${CURATED_URI}imports_spark/" \
  --exclude 'year=2024/month=11/*' --exclude 'year=2024/month=12/*'
aws s3 sync "${C_CURATED}models/logistics/" "${CURATED_URI}models/logistics/"
aws s3 sync "${C_CURATED}review/thresholds/" "${CURATED_URI}review/thresholds/"
python -m colombia_impo.incremental.update_month --month 2024-11
streamlit run app/Home.py
# In a second terminal, with the same environment:
python -m colombia_impo.incremental.update_month --month 2024-11
```

The first command to update November reports cleaned and listed row counts after
all writes succeed. The second prints `skipped` for the same source URI and ETag.
Use `--force` after a rule change and `--master spark://HOST:7077` for an
existing cluster. Run one updater at a time per output prefix because benchmark
tables are shared across months. A failed stage is recorded and the next run
rebuilds its outputs. D calls C's `review.score.score_months` with a single source month. It uses the frozen
model and verifies the stored rule version before publishing the review partition.

For Airflow, install the project and its dependencies in the worker environment
and place `dags/monthly_update_dag.py` in its DAG folder. The manual DAG accepts
`month`, `force` and `master`. Its five tasks pass the source version and counts
through XCom. The DAG was exercised with Airflow 2.11.0.

```bash
airflow dags trigger colombia_impo_monthly_update --conf '{"month":"2024-11","force":false}'
```
