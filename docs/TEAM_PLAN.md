# Team Plan

**Purpose:** who does what, what each member delivers, and how work is handed between members.

## Verified implementation status — November 30, 2026 (UTC)

| Part | Completed result | Evidence |
|---|---|---|
| A | 156 source months; 41,520,203 cleaned rows; all months reconciled after accounting for 5 malformed rows | `results/pipeline/full_clean_run.json` |
| B | 41,380,303 eligible rows; 156 monthly, 13 annual, 443 group and 13 fixed-basket rows | `results/benchmark/`, `results/benchmark/run_summary.json` |
| C | Both models trained in the current bucket; 2023/2024 evaluation; 4,002 threshold rows and 40,019 review records for 2024 | `results/modeling/`, `results/review/`, full pipeline audit |
| D | Full 10-task DAG, 6-task monthly DAG, repeat-skip check and five Streamlit pages verified | `results/incremental/full_pipeline_run.json`, `dashboard_ui_checks.json` |

Current output: `s3://dsan6000-ts1553/colombia-impo/curated/`. Follow
[DEMO.md](DEMO.md) to open the app, inspect the successful Airflow runs, or repeat
the demonstration. The milestones below retain the course deliverables; they
are not a list of currently unimplemented functions. The report source now reads
the current CSV/JSON evidence. Named team authorship and any submission-specific
formatting should be confirmed by the team before submission; the report uses
the collective author name "DSAN 6000 Project Team".

## 1. Project overview

The project uses Colombian import customs declarations for 2012–2024 (156 monthly CSVs, about 41.5 million records) to study the level, variation and predictability of freight burden, and builds a cost review list from it.

| Question | Content |
|---|---|
| RQ1 | How does freight burden vary over time and across products, origin countries, transport modes and entry points? |
| RQ2 | Beyond FOB value and weight, does logistics information improve out-of-time freight prediction? |
| RQ3 | Can comparable-group benchmarks flag records whose freight deviates clearly, for manual review? |

**Data storage:** raw CSVs are in the course S3 bucket (read-only). A PySpark pipeline cleans them into year/month-partitioned Parquet in each member's own bucket, and every later step reads that Parquet. This repository holds only code, small result tables and the report, never raw data or credentials.

**Overall flow:**

```
raw CSV (course bucket)
  │  A: manifest, cleaning, quality flags
  ▼
imports_spark/ ──► B: benchmarks ──► benchmark/ ──────────────► report, app
       └─────────► C: training ──► models/ ──► C: thresholds and scoring ──► review_list/ ──► app
D: orchestrates full B/C training or a monthly update, records registry/ events,
   and publishes verified small tables under dashboard/releases/
```

**Layout:**

```
configs/            tunable parameters (YAML), one file per stage
src/colombia_impo/
  common/           shared modules: settings, Spark session, table paths, sample definition
  pipeline/         cleaning, quality checks, Spark evidence
  benchmark/        freight-burden benchmarks (RQ1)
  modeling/         prediction models and out-of-time evaluation (RQ2)
  review/           review thresholds and review list (RQ3)
  incremental/      one-month incremental update and processing registry
dags/               Airflow DAGs for full B/C publication and monthly updates
app/                Streamlit query prototype
report/             Quarto final report
tests/              stage and integration tests
docs/               interfaces, data dictionary, cloud usage log, cluster how-to, this plan
results/            small CSV outputs used by the report and app
eda/                submitted EDA progress report
```

## 2. Roles at a glance

| Owner | Core responsibility | Final deliverables |
|---|---|---|
| A | Data cleaning and quality control, Spark evidence | `imports_spark/` (with quality flags), quality report, reconciliation, Spark evidence and storage comparison |
| B | Freight-burden benchmarks | Four benchmark tables under `benchmark/` |
| C | Prediction models, out-of-time evaluation, review scoring | `models/`, `predictions/`, `review/thresholds`, `review_list/`, evaluation results |
| D | Incremental update and query app | One-month update, processing registry, Airflow DAG, Streamlit app |
| B + C | Agree on comparable-group levels and fallback order | `group_fallback` in `configs/review.yaml` |
| All | Final report | Each member's sections in `report/index.qmd` |

## 3. Collaboration rules

**Interface definitions**
- `common/tables.py`: definitions of the shared processing tables. Dashboard
  release files and manifests are defined in `incremental/demo.py` and documented
  in `docs/INTERFACES.md`.
- `docs/INTERFACES.md`: the written version of those definitions, with fields, types, units, writer and readers.

**Handoff rules**
- The upstream member writes results to the location defined in `tables.py`; downstream members read from there.
- To change a shared table's columns, update `tables.py` and `INTERFACES.md` first, then tell every downstream member.
- The eligible sample is always selected with `eligible()` in `common/sample.py`; no module defines its own.
- Tunable parameters go in `configs/*.yaml`, not hard-coded.

**Code rules**
- The A/B/C stages and D orchestration are implemented. Preserve their public
  function contracts when changing behavior, and document new entry points.
- Run the tests relevant to changed behavior. Record actual cluster evidence
  separately from local tests and from historical screenshots.

## 4. Tasks by member

### A: Data cleaning and quality control (proposal steps 1–3 and Spark evidence)

**Scope:** `src/colombia_impo/common/`, `src/colombia_impo/pipeline/`, `docs/`, `configs/pipeline.yaml`

**Tasks**

| Task | File |
|---|---|
| Step 1: file manifest (done) | `pipeline/build_manifest.py` |
| Steps 2–3: CSV to partitioned Parquet (done) | `pipeline/ingest_spark.py` |
| Step 2: add three quality flag columns | `pipeline/ingest_spark.py` |
| Step 2: monthly counts of each flag | `pipeline/quality_report.py` |
| Step 3: per-month check of row counts and FOB totals | `pipeline/reconcile.py` |
| Spark evidence: parse event logs, count tasks and failures per executor | `pipeline/spark_evidence.py` |
| Storage comparison: time and bytes read for the same query on CSV and Parquet | `pipeline/storage_benchmark.py` |
| Cluster session records | `docs/CLOUD_USAGE_LOG.md` |
| Maintain data dictionary and interface docs | `docs/DATA_DICTIONARY.md`, `docs/INTERFACES.md` |

The three quality flags:
- `flag_nonpositive_value`: value is not positive
- `flag_invalid_month`: month is invalid
- `flag_placeholder_freight`: freight is a placeholder value; threshold in `configs/pipeline.yaml`

**Deliverables**
- `imports_spark/` on S3, partitioned by `year=/month=`, with the quality flag columns
- `quality/flagged_records` on S3: records with at least one quality flag
- Quality report and reconciliation results (small CSVs in `results/pipeline/`)
- Spark evidence and storage comparison results, cited in the Spark usage report

**Interfaces**
- Upstream: raw CSVs in the course bucket
- To B, C, D: `imports_spark/`, including the three quality flags
- To B, C: `eligible()` in `common/sample.py`
- To D: the `--months` option of `ingest_spark.py` (already implemented), which rewrites only the given months

### B: Freight-burden benchmarks (proposal step 4, RQ1)

**Scope:** `src/colombia_impo/benchmark/`, `configs/benchmark.yaml`

**Tasks**

| Task | File |
|---|---|
| Base metrics: overall burden (total freight ÷ total FOB), freight per kg, median record burden, support (records, FOB, coverage) | `benchmark/metrics.py` |
| Monthly and annual trends | `benchmark/trends.py` |
| Burden by HS2, origin country, transport mode and entry point, with a sparse-group flag | `benchmark/group_compare.py` |
| Fixed-basket index: 2019 FOB shares of each "HS2 × mode" group as weights, separating changes in product mix from changes in freight level | `benchmark/fixed_basket.py` |
| Entry script: runs the steps above and writes the results | `benchmark/build_benchmarks.py` |
| Agree on the fallback order with C | `configs/review.yaml` |

**Deliverables**

| Table (`tables.py` constant) | S3 location | Content |
|---|---|---|
| `BENCHMARK_MONTHLY` | `benchmark/trend_monthly` | Monthly burden and support |
| `BENCHMARK_ANNUAL` | `benchmark/trend_annual` | Annual burden and support |
| `BENCHMARK_GROUPS` | `benchmark/group_burden` (partitioned by `level=`) | Burden, support and sparse flag per group level |
| `BENCHMARK_FIXED_BASKET` | `benchmark/fixed_basket` | Fixed-basket burden per year |

Small CSV copies of each table also go to `results/benchmark/` for the report.

**Interfaces**
- Upstream: A's completed `imports_spark/`, filtered with `sample.eligible()`.
- To C: group levels and record counts per group, used to set the fallback order for review thresholds.
- To D: `build_benchmarks.build_all(imports)` to refresh benchmarks in the one-month update; the `benchmark/` tables for the app's Cost Overview and Comparable Groups pages.

### C: Prediction models and review scoring (proposal steps 5–7, RQ2 and RQ3)

**Scope:** `src/colombia_impo/modeling/`, `src/colombia_impo/review/`, `configs/modeling.yaml`, `configs/review.yaml`

**Tasks**

| Task | File |
|---|---|
| Step 5: split by year (2022 train, 2023 validation, 2024 holdout); exclude target-derived fields such as CIF | `modeling/dataset.py` |
| Step 5: preprocessing pipeline (StringIndexer → OneHotEncoder → VectorAssembler), fitted on training data only | `modeling/features.py` |
| Step 5: train the baseline model (log FOB, log weight) and the logistics model (adds HS2, countries, mode, entry point, month) | `modeling/train.py` |
| Step 6: log MAE and log RMSE overall and by month, mode, HS2, shipment size and sparse channel | `modeling/evaluate.py` |
| Step 7: log residuals on 2023 data; thresholds per comparable group | `review/calibrate.py` |
| Step 7: score records with the frozen model and thresholds; produce the review list | `review/score.py` |

**Deliverables**

| Table (`tables.py` constant) | S3 location | Content |
|---|---|---|
| `MODEL_BASELINE`, `MODEL_LOGISTICS` | `models/baseline`, `models/logistics` | The two trained PipelineModels |
| `PREDICTIONS` | `predictions` (partitioned by `model=/year=`) | Predictions from each model |
| `REVIEW_THRESHOLDS` | `review/thresholds` | Threshold per comparable group |
| `REVIEW_LIST` | `review_list` (partitioned by `year=/month=`) | Review list |

Review list columns: `source_file`, `year`, `month`, `hs2`, `origin_country`, `transport_mode`, `freight_usd`, `predicted_freight_usd`, `residual`, `threshold`, `level`, `group_records`, the quality flag columns, `rule_version`. Evaluation results are saved as small CSVs in `results/modeling/`.

**Interfaces**
- Upstream: A's `imports_spark/` and `sample.eligible()`; B's group levels and fallback order
- To D: `score.py --months` and its functions for one-month scoring. Scoring only reads the frozen model and thresholds and must not retrain.
- Rule version: whenever thresholds or the model change, bump `rule_version` in `configs/review.yaml`; it is written into the review list and the processing registry.

### D: Incremental update and query app (proposal step 8 and query prototype)

**Scope:** `src/colombia_impo/incremental/`, `dags/`, `app/`

**Tasks**

| Task | File |
|---|---|
| Processing registry: file, version, status, time, input rows, output rows, rule version; a month is marked done only after its write succeeds | `incremental/registry.py` |
| One-month update, demonstrated with 2024-11 as the new month; re-running must not duplicate rows | `incremental/update_month.py` |
| Airflow DAG: the one-month update steps as dependent tasks | `dags/monthly_update_dag.py` |
| Full B/C training, evaluation and validated dashboard publication | `dags/dashboard_pipeline_dag.py`, `incremental/demo.py` |
| Data access layer: published summaries, model evaluation and filtered individual review records | `app/data_access.py` |
| Home, Cost Overview, Comparable Groups, Review List and Model Evaluation pages | `app/Home.py`, `app/pages/*.py` |

Order of the one-month update (`update_month.process_month`):
1. Check the registry to see whether the month is already processed
2. Call A's cleaning step to overwrite that month's partition
3. Call B's step to refresh the benchmark tables
4. Call C's step to produce that month's review list
5. Write the registry entry

The monthly Airflow DAG adds a sixth task that refreshes and verifies the
dashboard release. The standalone CLI ends after step 5. A repeat skips steps
2–5 for the same successful source version; Airflow still runs publication.

**Deliverables**
- A working `python -m colombia_impo.incremental.update_month --month 2024-11 [--force]`
- The `registry/` table on S3
- Both Airflow DAG files and the release publication helper
- A running Streamlit app (`streamlit run app/Home.py`)

**Interfaces**

D calls the entry points below without changing their code; if one does not meet the need, its owner adds what is missing.

| Entry point | Owner | Input | Expected output |
|---|---|---|---|
| `ingest_spark`, `--months YYYY-MM` | A | Given month | Overwrites that month's partition in `imports_spark/`; returns rows written |
| `build_benchmarks.build_all(imports)` | B | `imports_spark/` data | Benchmark tables (`dict[str, DataFrame]`) |
| `review.score.score_months` | C | Eligible rows for the given source month and frozen artifacts | Replaces the selected review partition and returns the listed count to D |

The app's default source reads a verified dashboard release. The Review List
reads C's actual `review_list/` records when the release indicates they are
available. Snapshot mode provides local benchmark, evaluation and review-summary
CSV views. The completed run used the user's S3 outputs throughout.

### All: Final report

**Scope:** `report/index.qmd` (Quarto manuscript, HTML and PDF output)

| Section | Owner |
|---|---|
| Data processing and Spark usage | A |
| RQ1 freight-burden benchmarks | B |
| RQ2 prediction and out-of-time evaluation, RQ3 review list | C |
| Incremental update and query app | D |

**Requirements**
- Figures and result tables in the report read the small CSV/JSON files under
  `results/`; the report does not read S3 directly. Prose describes the dated run.
- Add all references to `report/references.bib`.

## 5. Milestones

Dates follow the course schedule in the proposal. Each row lists what a member hands in before that date.

| Date | Course deliverable | A | B | C | D |
|---|---|---|---|---|---|
| 11/22 | EDA update | Done | Done | Done | Done |
| 11/29 | Spark usage report: code, outputs, node participation, run notes | Quality flags and reconciliation; full ingest run on the EC2 cluster; Spark evidence and storage comparison; `CLOUD_USAGE_LOG.md` filled in; draft of the Spark section | `metrics.py` and `trends.py` run on the cluster; first monthly and annual trend tables | Baseline vs logistics models reproduced on the cluster (2022 train, 2023 validation); first log MAE and log RMSE | `registry.py`; app skeleton running on mock data |
| 12/6 | Slides: findings, methods, system flow, demo, limitations | Data and Spark slides | Group comparison and fixed basket done; RQ1 findings and slides | Group-level evaluation, thresholds and review list done; RQ2 and RQ3 findings and slides | One-month update for 2024-11 working; Airflow DAGs; five app pages on real tables; live demo |
| 12/13 | Final report: Quarto page, accessible PDF, results, reproduction entry | Data and Spark section; final `DATA_DICTIONARY.md` and `INTERFACES.md` | RQ1 section; final CSVs in `results/benchmark/` | RQ2 and RQ3 sections; final CSVs in `results/modeling/` | Incremental update and app section; reproduction commands checked end to end |

## 6. Setup and running

**Install**

```bash
uv venv .venv
uv pip install --python .venv/bin/python -r requirements.txt
uv pip install --python .venv/bin/python -e .
cp .env.example .env   # set CURATED_URI to a bucket you can write to
```

**AWS credentials:** use the instance profile or current Learner Lab session
credentials in `~/.aws/credentials`. Refresh temporary credentials when the
session expires. Keep them outside the repository. On the configured master,
reuse the installed environments and `.env`; the install block is for a new checkout.

**Run**

```bash
.venv/bin/python -m colombia_impo.pipeline.build_manifest      # A: file manifest
.venv/bin/python -m colombia_impo.pipeline.ingest_spark        # A: cleaning and Parquet
.venv/bin/python -m colombia_impo.benchmark.build_benchmarks   # B: benchmarks
.venv/bin/python -m colombia_impo.modeling.train               # C: training
.venv/bin/python -m colombia_impo.modeling.evaluate --split validation     # C: evaluation
.venv/bin/python -m colombia_impo.modeling.evaluate --split holdout        # C: held-out evaluation
.venv/bin/python -m colombia_impo.review.calibrate             # C: thresholds
.venv/bin/python -m colombia_impo.review.score --year 2024                 # C: all review months
.venv/bin/python -m colombia_impo.incremental.update_month --month 2024-11 # D: one-month update
.venv/bin/python -m streamlit run app/Home.py                   # D: query app
.venv/bin/python -m pytest                                     # tests
```

On the EC2 cluster add `--master spark://<master-private-ip>:7077`; see `docs/SPARK_PIPELINE.md`.
For the integrated workflow use [DEMO.md](DEMO.md), including the separate
Airflow environment and browser port forwarding. Report rendering is covered by
[report/README.md](../report/README.md).
