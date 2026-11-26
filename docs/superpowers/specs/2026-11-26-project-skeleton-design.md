# Project Skeleton Design

Date: 2026-11-26
Status: approved in discussion, pending written review

## Goal

Lay out every folder and file the four-person team needs for the rest of the project, so each member opens an existing file and fills it in instead of creating files. The layout follows the proposal's eight implementation steps and the A/B/C/D roles.

## Decisions

| Topic | Decision |
|---|---|
| Stub depth | Every function has its final name, type hints and a docstring (inputs, outputs, metric definition); the body is `raise NotImplementedError`. Entry scripts have `main()` and argument parsing. |
| Scope | Core deliverables only: data layer, cost benchmarks, baseline vs logistics models, group errors, review scoring, one-month incremental demo, query prototype, final report. No files for optional extensions (2025 code mapping, HS4/HS6, non-linear models). |
| Query prototype | Streamlit, three pages, reads summary tables only. |
| Report | Quarto manuscript only (HTML + PDF). No slides folder. |
| Layout | `src/` package grouped by pipeline step, plus `tests/`, `configs/`, `docs/`, and root-level `dags/`, `app/`, `report/`, `results/`. |
| Existing code | `pipeline/` moves into the package; `eda/` stays as it is. |

## Directory layout

```
pyproject.toml
requirements.txt
.env.example
README.md

configs/
  pipeline.yaml
  benchmark.yaml
  modeling.yaml
  review.yaml

src/colombia_impo/
  common/       config.py  spark_session.py  params.py  tables.py  sample.py
  pipeline/     build_manifest.py  ingest_spark.py  quality_report.py
                reconcile.py  spark_evidence.py  storage_benchmark.py
  benchmark/    metrics.py  trends.py  group_compare.py  fixed_basket.py  build_benchmarks.py
  modeling/     dataset.py  features.py  train.py  evaluate.py
  review/       calibrate.py  score.py
  incremental/  registry.py  update_month.py

tests/          common/  pipeline/  benchmark/  modeling/  review/  incremental/
dags/           monthly_update_dag.py
app/            Home.py  data_access.py
                pages/1_Cost_Overview.py  pages/2_Comparable_Groups.py  pages/3_Review_List.py
report/         _quarto.yml  index.qmd  references.bib
docs/           interfaces.md  data_dictionary.md  cloud_usage_log.md  superpowers/specs/
results/        benchmark/  modeling/  review/
eda/            unchanged
```

Every Python package folder also gets an `__init__.py`. Code runs from the repository root as modules, for example `python -m colombia_impo.pipeline.ingest_spark`, after `pip install -e .`.

## File purposes

### Root

| File | Purpose |
|---|---|
| `pyproject.toml` | Declares the `colombia_impo` package (src layout) and pytest settings (`testpaths = ["tests"]`). |
| `requirements.txt` | Pinned dependencies; adds `streamlit` and `pyyaml`. |
| `.env.example` | S3 location template (exists). |
| `README.md` | Setup, how to run each step, folder overview, owner per folder. |

### `configs/` — tunable parameters, no secrets

| File | Content | Used by |
|---|---|---|
| `pipeline.yaml` | Study years 2012–2024; file filter rules. | A |
| `benchmark.yaml` | Fixed-basket base year 2019; grouping levels; minimum records per group. | B |
| `modeling.yaml` | Train 2022, validation 2023, holdout 2024; feature columns; regression parameters. | C |
| `review.yaml` | Calibration year; deviation threshold; fallback grouping order; `rule_version`. | C, B |

### `src/colombia_impo/common/` — shared contract (maintained by A)

| File | Purpose |
|---|---|
| `config.py` | Reads `.env`: `RAW_URI`, `CURATED_URI`, `AWS_REGION` (moved from `pipeline/`). |
| `spark_session.py` | SparkSession with s3a credentials, local or cluster (moved from `pipeline/`). |
| `params.py` | Loads `configs/*.yaml` into frozen dataclasses. |
| `tables.py` | Single definition of every shared table: S3 location and column names. Other modules import paths from here and never build them by hand. |
| `sample.py` | Single definition of the eligible sample (valid month, positive weight/FOB/freight, 2012–2024, quality flags). Used by both benchmark and modeling. |

### `pipeline/` — A, proposal steps 1–3 and Spark evidence

| File | Purpose | State |
|---|---|---|
| `build_manifest.py` | Lists the 156 monthly CSVs on S3, one file per month. | Done |
| `ingest_spark.py` | CSV to year/month-partitioned Parquet. To add: quality flag columns (`flag_nonpositive_value`, `flag_invalid_month`, `flag_placeholder_freight`). | Done; flags to add |
| `quality_report.py` | Per-month counts of each quality flag; list of flagged records. | Stub |
| `reconcile.py` | Per-month check that raw CSV and Parquet agree on row count and FOB total (step 3 acceptance). | Stub |
| `spark_evidence.py` | Reads a Spark event log and summarises tasks and failures per executor and host (evidence for the Spark usage report). | Stub |
| `storage_benchmark.py` | Runs the same query on CSV and on Parquet and records time and bytes read. | Stub |

### `benchmark/` — B, step 4 (research question 1)

| File | Purpose |
|---|---|
| `metrics.py` | Overall burden (total freight ÷ total FOB), freight per kg, median record burden, support (records, FOB, coverage). |
| `trends.py` | Monthly and annual trend tables. |
| `group_compare.py` | Burden by HS2, country, mode and entry point, with support and a sparse-group flag. |
| `fixed_basket.py` | Fixed composition: 2019 FOB weights per HS2 × mode, applied to each year's group burdens. |
| `build_benchmarks.py` | Entry script: runs the above, writes tables to `benchmark/` on S3 and small copies to `results/benchmark/`. |

### `modeling/` — C, steps 5–6 (research question 2)

| File | Purpose |
|---|---|
| `dataset.py` | Year-based train/validation/holdout split; allowed features; excluded target-derived fields (e.g. CIF). |
| `features.py` | StringIndexer → OneHotEncoder → VectorAssembler pipeline, fitted on training data only. |
| `train.py` | Scale baseline (log FOB, log weight) and logistics model (adds HS2, countries, mode, entry, month); saves both PipelineModels to `models/`. |
| `evaluate.py` | Log MAE and log RMSE overall, by month, mode, HS2, size and sparse channel; writes `results/modeling/`. |

### `review/` — C with B, step 7 (research question 3)

| File | Purpose |
|---|---|
| `calibrate.py` | Residuals (log actual − log predicted) on the calibration year; thresholds per comparable group with fallback to coarser groups when support is low. |
| `score.py` | Scores records with the frozen model and thresholds; writes the review list (actual, predicted, score, threshold, comparable group, support, quality flags, rule version). |

### `incremental/` and `dags/` — D, step 8

| File | Purpose |
|---|---|
| `incremental/registry.py` | Processing registry: file, version, status, time, input/output rows, rule version. A month is marked done only after its write succeeds. |
| `incremental/update_month.py` | One month end to end: check registry → clean → overwrite that partition → refresh benchmarks → score → refresh review list. Re-running a month does not duplicate rows. |
| `dags/monthly_update_dag.py` | Airflow DAG that calls the `update_month` steps as dependent tasks. |

### `app/` — D, query prototype

| File | Purpose |
|---|---|
| `Home.py` | Streamlit entry page. |
| `data_access.py` | Reads benchmark tables and the review list from S3 (summary tables only). |
| `pages/1_Cost_Overview.py` | Trends and group burdens. |
| `pages/2_Comparable_Groups.py` | Look up a comparable group's benchmark and support. |
| `pages/3_Review_List.py` | Filter and sort the review list; show why each record is listed. |

### `report/` — whole team

| File | Purpose |
|---|---|
| `_quarto.yml` | Quarto manuscript settings, HTML and PDF output. |
| `index.qmd` | Final report, one section per research question, owner named in each section. |
| `references.bib` | Related work cited in the proposal. |

### `docs/` and `results/`

| Path | Purpose | Owner |
|---|---|---|
| `docs/interfaces.md` | Human-readable version of `tables.py`: fields, types, units, writer and readers of each table. | A |
| `docs/data_dictionary.md` | Raw field, cleaned field, meaning, unit, code system. | A |
| `docs/cloud_usage_log.md` | EC2 configuration, run time and shutdown record per cluster session. | A |
| `results/` | Small CSV summary tables tracked in git, read by the report and app. | B, C |

### `tests/`

Mirrors `src/colombia_impo/`. Existing pipeline tests move to `tests/common/` and `tests/pipeline/`. Each new module gets a test file whose tests are marked `skip` with a one-line description of what to check; the owner removes the skip when the code is written.

## Data flow

All large tables live under `CURATED_URI`; their names are defined once in `common/tables.py`.

| Location | Writer | Readers |
|---|---|---|
| `imports_spark/` | A | B, C, D |
| `benchmark/` | B | report, app |
| `models/baseline/`, `models/logistics/` | C | review, incremental |
| `predictions/`, `review_list/` | C | app, incremental |
| `registry/` | D | D |

```
raw CSV (course bucket, read-only)
  │  A: build_manifest, ingest_spark
  ▼
imports_spark/ ──► B: build_benchmarks ──► benchmark/ ──► report, app
       └────────► C: train ──► models/ ──► C: calibrate, score ──► review_list/ ──► app
D: update_month runs these steps for one new month and records them in registry/
```

## Proposal steps to files

| Step | Files (under `src/colombia_impo/` unless noted) | Owner |
|---|---|---|
| 1 File manifest | `pipeline/build_manifest.py` | A |
| 2 Format and quality flags | `pipeline/ingest_spark.py`, `quality_report.py` | A |
| 3 Partitioned Parquet and reconciliation | `pipeline/ingest_spark.py`, `reconcile.py` | A |
| Spark usage evidence | `pipeline/spark_evidence.py`, `storage_benchmark.py`, `docs/cloud_usage_log.md` | A |
| 4 Cost benchmarks | `benchmark/*` | B |
| 5 Prediction models | `modeling/dataset.py`, `features.py`, `train.py` | C |
| 6 Out-of-time evaluation | `modeling/evaluate.py` | C |
| 7 Review scoring | `review/calibrate.py`, `score.py` | C, B |
| 8 Incremental update | `incremental/*`, `dags/monthly_update_dag.py` | D |
| Query prototype | `app/*` | D |
| Final report | `report/*` | All |

## Changes to existing code

- Move `pipeline/*.py` into `src/colombia_impo/pipeline/`; move `config.py` and `spark_session.py` into `common/`; switch imports to package imports.
- Move `pipeline/test_*.py` into `tests/common/` and `tests/pipeline/`.
- Move `pipeline/manifest/` and `pipeline/logs/` to `results/pipeline/`; move `pipeline/README.md` content into the root README and `docs/`.
- Update `eda/plot_style.py` to import settings from `colombia_impo.common.config`.
- Adding the quality flag columns to `ingest_spark.py` is A's first task, not part of the skeleton commit.

## Acceptance

- `pip install -e .` succeeds and every stub module imports without error.
- `pytest` from the root runs `tests/`: the existing 24 pipeline tests pass and new stub tests are skipped. `pytest eda` still passes the 12 EDA tests.
- Every stub file starts with a docstring naming its owner, proposal step, inputs and outputs.
- No file outside this list is needed for the core deliverables.
