# Colombian Import Freight Costs: Benchmarks, Prediction and Review

DSAN 6000 final project. We built a PySpark pipeline on an AWS EC2 Spark cluster. It turns 13 years of
Colombian import declarations (41.5 million records, 9.9 GB of CSV) into freight-cost benchmarks, an
out-of-time freight prediction model and a review list that can be updated each month. Airflow orchestrates the
stages, and a Streamlit app serves the results.

```mermaid
flowchart LR
    RAW[("Course S3 bucket<br/>156 monthly CSVs, 9.9 GB")]
    ING["PySpark ingest<br/>clean, flag, reconcile"]
    PQ[("Cleaned Parquet on S3<br/>imports_spark/year=/month=")]
    BEN["Freight-burden<br/>benchmarks (RQ1)"]
    MOD["Spark ML models<br/>baseline vs logistics (RQ2)"]
    REV["Thresholds and scoring<br/>review list (RQ3)"]
    REL[("Validated dashboard<br/>release on S3")]
    APP["Streamlit app"]
    AF{{"Airflow DAGs"}}
    RAW --> ING --> PQ
    PQ --> BEN --> REL
    PQ --> MOD --> REV --> REL
    REL --> APP
    AF -.-> BEN & MOD & REV & REL
```

**Contents:** [1. Team](#1-team-members) · [2. Background and questions](#2-background-and-research-questions) ·
[3. Data](#3-data-source) · [4. PySpark processing and training](#4-data-processing-and-model-training-with-pyspark) ·
[5. Results](#5-results-eda-and-review-list) · [6. Streamlit demo](#6-streamlit-demo) ·
[7. Milestone reports](#7-milestone-reports) · [8. Reproduce](#8-how-to-reproduce) ·
[9. Repository layout](#9-repository-layout) · [10. Limitations](#10-limitations)

---

## 1. Team members

| Name | Email | Role | Responsibilities |
|---|---|---|---|
| Bo Zhu | bz263@georgetown.edu | A | Data processing and Spark usage: manifest, CSV → Parquet ingest, quality flags, reconciliation, storage comparison, Spark cluster evidence (`pipeline/`) |
| Jing Tan | jt1573@georgetown.edu | B | RQ1 freight-burden benchmarks: burden metrics, monthly and annual trends, group comparisons, 2019 fixed-basket index (`benchmark/`) |
| Yanmin Gui | yg452@georgetown.edu | C | RQ2 prediction and RQ3 review: features, baseline and logistics models, out-of-time evaluation, review thresholds and scoring (`modeling/`, `review/`) |
| Tianwei Shi | ts1553@georgetown.edu | D | Monthly updates and app: processing registry, one-month update, Airflow DAGs, dashboard publication, Streamlit app (`incremental/`, `dags/`, `app/`) |

---

## 2. Background and research questions

Freight is a direct cost of importing, but a declared freight charge means little on its own: USD 5,000 is
ordinary for a container of machinery and extreme for a small parcel. Colombian customs declarations record
each import's FOB value, declared freight, net weight, tariff code, origin country, transport mode and entry
point. That lets us compare freight with the value, weight and logistics context of the goods. Our main measure is
**freight burden**, total freight divided by total FOB value. The study period, 2012–2024, includes the
2021–2022 global shipping shock.

| | Research question | How we answer it |
|---|---|---|
| **RQ1** | How does freight burden vary over time and across products (HS2), origin countries, transport modes and entry points? | Spark aggregations: monthly and annual trends, group benchmarks, a 2019 fixed-basket index |
| **RQ2** | Beyond FOB value and weight, does logistics information improve out-of-time freight prediction? | Spark ML: a value-and-weight baseline vs. a logistics model, trained on 2022, validated on 2023, tested on 2024 |
| **RQ3** | Can comparable-group benchmarks flag declarations whose freight deviates clearly from comparable history, for manual review? | Residual thresholds per comparable group with fallback levels, applied month by month |

A listed declaration is a lead for manual review, not a finding of fraud.

---

## 3. Data source

Colombian import declaration microdata: monthly *Impo* files whose codes follow the
[DANE IMPO dictionary](https://microdatos.dane.gov.co/index.php/catalog/473/variable/F10/V390?name=VIATRANS).
The course provides them read-only at `s3://dsan6000-final/colombia-customs/`.

| | |
|---|---|
| Coverage | January 2012 – December 2024: 156 monthly CSV files, one per month (`Impo_<year>/<NN_Month>/<Month>.csv`) |
| Raw size | 9.86 GB of CSV, 41,520,208 rows |
| Unit | One customs declaration record (a shipment can span several declarations) |
| After cleaning | 41,520,203 rows in 485 MB of Zstandard Parquet; 5 malformed CSV rows (2022-05) excluded and accounted for |
| Analysis sample | 41,380,303 eligible declarations: valid declaration month in 2012–2024, positive weight, FOB value and freight |

| Raw field | Cleaned column | Meaning |
|---|---|---|
| `FECH` | `fech_year`, `fech_month` | Declaration year and month (`YYMM`) |
| `NABAN` | `hs2` | First two digits of the 10-digit tariff code (HS chapter) |
| `PAISGEN`, `PAISPRO` | `origin_country`, `dispatch_country` | ALADI codes of the origin and dispatch countries |
| `VIATRANS` | `transport_mode` | 1 maritime, 3 land, 4 air (full list in the data dictionary) |
| `CODLUIN`, `LUIN` | `entry_code`, `entry_name` | Customs entry point |
| `CUIDAEXP` | `exporter_city` | Exporter city (free text) |
| `PNK` | `net_weight_kg` | Net weight (kg) |
| `VAFODO` | `fob_usd` | FOB value (USD) |
| `FLETE` | `freight_usd` | Declared freight (USD), the prediction target |

The raw files are messy. They have header and delimiter variants, decimal commas, a `1.79769e+308`
missing-value sentinel, and one month (2023-07) stores tariff codes as formatted numbers (`8.409.993.000,00`).
The parser handles all of these. Instead of silently dropping suspicious records, it adds three quality
flags: nonpositive value (139,899 rows), invalid month (5) and placeholder freight of USD 0.04 or less
(451,931). Every column is defined in [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md).

---

## 4. Data processing and model training with PySpark

### 4.1 Spark cluster and storage

Every heavy step is a PySpark 3.5.7 job on a Spark standalone cluster on AWS EC2: one t3.large master and two
worker nodes, running Java 17. Each worker offers Spark 2 cores and 4 GiB and runs one 2-core, 3 GiB executor.
Spark reads and writes S3 through the `s3a://` connector, using the EC2 instance role's credentials. Outputs go to
the team's own prefix, `CURATED_URI` (the verified run used `s3://dsan6000-ts1553/colombia-impo/curated/`).
This repository keeps only code and small CSV/JSON summaries, never raw data or credentials.

The [Spark usage milestone report](docs/spark_usage_report.html) shows the Spark master UI with both workers
alive, an application's Executors tab and per-worker task counts for the ingest, benchmark, modeling and review
applications of the November 27–28 runs (how to open it: [section 7](#7-milestone-reports)).

Spark applications in the verified runs (UTC, November 29–30, 2026). Every application with a task count
completed tasks on both workers. The few failed task attempts (for example S3 credential initialization) were
retried successfully.

| Stage | Spark application | Duration | Successful tasks |
|---|---|---|---|
| Ingest 156 CSVs → Parquet | `app-20261129052042-0000` | 10.5 min | 662 (331 per worker) |
| Quality report | `app-20261129053124-0001` | 1.3 min | – |
| CSV–Parquet reconciliation | `app-20261129053252-0002` | 4.4 min | – |
| CSV vs. Parquet storage comparison | `app-20261129053727-0003` | 0.6 min | – |
| Freight-burden benchmarks | `app-20261129233242-0000` | 8.7 min | 1,296 |
| Train both models | `app-20261129234128-0001` | 1.9 min | 85 |
| Evaluate on 2023 (validation) | `app-20261129234342-0002` | 3.5 min | 214 |
| Evaluate on 2024 (holdout) | `app-20261129234718-0003` | 2.9 min | 210 |
| Calibrate review thresholds | `app-20261129235018-0004` | 1.1 min | 1,051 |
| Score 2024 review list | `app-20261129235145-0005` | 1.7 min | 52 |
| Monthly update: clean 2024-11 | `app-20261129235401-0006` | 0.5 min | 10 |
| Monthly update: refresh benchmarks | `app-20261129235441-0007` | 5.2 min | 119 |
| Monthly update: score 2024-11 | `app-20261130000004-0008` | 1.1 min | 41 |

Evidence: [results/pipeline/full_clean_run.json](results/pipeline/full_clean_run.json),
[results/incremental/full_pipeline_run.json](results/incremental/full_pipeline_run.json),
[results/incremental/spark_evidence/](results/incremental/spark_evidence/) and
[docs/CLOUD_USAGE_LOG.md](docs/CLOUD_USAGE_LOG.md).

### 4.2 Ingest and quality control: `src/colombia_impo/pipeline/`

| Step | Module | What it does |
|---|---|---|
| Manifest | `build_manifest` | Lists the course bucket and fixes exactly one CSV per month, recording its S3 key, size and ETag |
| Ingest | `ingest_spark` | Reads every CSV as text with its detected header and delimiter, drops rows with the wrong field count, parses numbers, derives `hs2`, adds the quality flags and writes Zstandard Parquet partitioned by `year=/month=` |
| Quality report | `quality_report` | Monthly flag counts and a table of flagged records |
| Reconciliation | `reconcile` | Re-reads the raw CSVs in permissive mode and checks each month's rows and FOB total against the Parquet |
| Storage comparison | `storage_benchmark` | Runs the same annual-burden query on CSV and on Parquet, timing it and reading input bytes from the Spark event log |
| Spark evidence | `spark_evidence` | Summarizes tasks and failures per executor from an event log |

Results: all 156 months reconcile. The 5 malformed raw rows are counted separately, and the largest
relative FOB difference is 4.1 × 10⁻¹⁴. Parquet is about 20× smaller than the CSVs (485 MB vs. 9.86 GB). For
three months of data, the same query took **2.5 s and read 5.6 MB from Parquet**, against 18.9 s and 164 MB from
CSV. One engineering detail: passing many `s3a://` paths to a single read failed under Learner Lab session
credentials. So each file is read in its own call and the frames are unioned, and the scan and write stay distributed.

### 4.3 Freight-burden benchmarks (RQ1): `src/colombia_impo/benchmark/`

`build_benchmarks` reads the cleaned Parquet once and caches the needed columns. It applies the shared
`eligible()` filter and builds four tables with Spark aggregations, written to S3 and copied to
[results/benchmark/](results/benchmark/):

- **Monthly and annual trends** (156 and 13 rows): records, totals, freight burden (a ratio of sums), freight
  per kg and the median record burden (`percentile_approx`).
- **Group benchmarks** (443 rows) by HS2 (97 groups), origin country (291), transport mode (8) and entry point
  (47). Each group has its FOB share, and groups with fewer than 30 records are flagged as sparse.
- **Fixed-basket index**: each year's burden reweighted to 2019 HS2 × mode FOB shares. It separates changes in
  freight level from changes in product and mode mix. Base-year coverage stays at or above 99.8% in every year.

### 4.4 Model training and evaluation (RQ2): `src/colombia_impo/modeling/`

- **Pipeline:** Spark ML `StringIndexer` (unseen categories kept) → `OneHotEncoder` → `VectorAssembler` →
  `LinearRegression` (ridge, `regParam` 1e-4). The label is `log1p(freight_usd)`. No CIF or freight-derived
  inputs are used.
- **Baseline model:** `log1p(FOB)` and `log1p(net weight)`. **Logistics model:** adds HS2, origin and dispatch
  country, transport mode, entry point and month.
- **Out-of-time split** by declaration year: train on 2022 (3.52 M rows), validate on 2023 (3.36 M) and hold out
  2024 (3.54 M). Preprocessing is fitted on 2022 only, and both fitted pipelines are saved to S3.
- `evaluate` writes predictions to S3, partitioned by `model=/year=`. It also writes log-MAE and log-RMSE tables,
  overall and by month, transport mode, HS2, FOB-size decile and sparse trade channel, to
  [results/modeling/](results/modeling/).

### 4.5 Review thresholds and scoring (RQ3): `src/colombia_impo/review/`

- `calibrate` fits one threshold per comparable group: the 99th percentile of the logistics model's 2023
  residuals (log actual minus log predicted freight). Only groups with at least 30 records get a threshold.
  The levels are tried from finest to coarsest: HS2 × origin × mode (3,622 thresholds) → HS2 × mode (279) → HS2 (97)
  → mode (4).
- `score` applies the frozen model and thresholds to a source month. Each declaration uses the finest supported
  level, and it is listed when its residual exceeds that level's threshold. Each row records actual and
  predicted freight, residual, threshold, comparison level, group support, quality flags and a `rule_version`.
  Scoring refuses thresholds whose rule version differs from the configuration.

### 4.6 Orchestration and monthly updates with Airflow: `dags/`, `src/colombia_impo/incremental/`

Two manually triggered Airflow 2.11 DAGs run the stages on the cluster:

```text
colombia_impo_dashboard_pipeline (10 tasks)
  check_a_data → build_benchmarks → c_train → c_validation → c_holdout → c_calibrate
  → c_score → collect_c_results → publish_dashboard → verify_dashboard

colombia_impo_monthly_update (6 tasks)
  find_new_months → clean_month → refresh_benchmarks → score_month → register_success → publish_dashboard
```

- **Monthly update:** replaces one source month's partition, refreshes the benchmarks and scores that month with
  the frozen model. It does not retrain.
- **Processing registry:** append-only Parquet events that record each attempt's source file (S3 URI and ETag).
  A month is skipped, with no Spark task, only when its latest attempt succeeded on the same file version;
  `force=true` reprocesses it.
- **Validated publication:** small result tables are uploaded to a new `dashboard/releases/<id>/` prefix and
  checked: 13 years, 156 months, four group levels, all 12 review months scored (a month that listed nothing keeps
  a zero row) and SHA-256 hashes. Only then does
  `dashboard/current.json`, the pointer the app reads, switch to the new release.

| Verified run | Result | Duration |
|---|---|---|
| `full_train_publish_20261129` | 10 of 10 tasks succeeded | 21 min |
| `monthly_demo_2024_11` | 6 of 6 succeeded: 314,750 cleaned rows, 4,227 review records for November 2024 | 7.5 min |
| `monthly_repeat_2024_11` | Same ETag: 5 data tasks skipped and no Spark application launched; publication succeeded | 10 s |

![Airflow: full pipeline graph](docs/screenshots/airflow_dashboard_pipeline.png)

![Airflow: monthly update and repeat skip](docs/screenshots/airflow_monthly_update.png)

---

## 5. Results: EDA and review list

### 5.1 Exploratory analysis and benchmarks (RQ1)

The EDA milestone report, with eight figures computed over the same eligible sample, is in
[eda/report/Colombia_Customs_EDA.html](eda/report/Colombia_Customs_EDA.html), and its figures are in
[eda/figures/](eda/figures/). The main findings, confirmed by the final benchmark tables:

![Annual freight burden and the 2019 fixed basket](report/figures/current_burden_trend.png)

- **The shipping shock.** Freight burden held between 4.4% and 4.9% from 2012 to 2019. It then rose to 7.6% in 2021
  and **8.4% in 2022**, fell to 5.4% in 2023 and stood at 5.9% in 2024, still above the 2019 level (4.5%). Freight per kg
  rose 2.8× from 2019 to 2022. The 2019 fixed basket follows the same path (8.6% in 2022), so the spike is not
  a shift in product or mode mix.
- **Transport mode.** Maritime carries 69% of FOB at a 5.95% burden. Air carries 18% at 3.87% but costs
  USD 3.35 per kg, against USD 0.07 for maritime. Land carries 13% at 4.54%.
- **Countries and entry points.** Burden ranges from 2.0% (France) and 3.3% (Mexico) to 7.3% (South Korea) and
  8.2% (Argentina). China (21% of FOB) is at 6.8% and the United States (26%) at 4.7%. Buenaventura, the
  Pacific port with 26% of FOB, is at 7.1%, against 5.1% for Cartagena and 3.9% for Bogotá (mostly air).
- **Benchmark support.** 56% of origin × entry point × mode channel-years have fewer than 30 records, but they hold only
  0.2% of records. That is why review thresholds use the finest group with enough support and fall back to coarser groups.
- **Scale.** Log freight correlates with log FOB (r = 0.86) and log weight (r = 0.83). This motivates the value-and-weight
  baseline, but a wide spread remains at a given scale.

| Transport mode | Origin country and entry point | Channel support |
|---|---|---|
| ![Burden by transport mode](eda/figures/fig3_mode_burden.png) | ![Burden by origin country and entry point](eda/figures/fig7_country_entry_burden.png) | ![Records per channel-year](eda/figures/fig8_channel_support.png) |

### 5.2 Prediction (RQ2)

| Split | Model | Records | log MAE | log RMSE |
|---|---|---|---|---|
| 2023 validation | Baseline (value, weight) | 3,356,827 | 0.920 | 1.156 |
| 2023 validation | Logistics | 3,356,827 | **0.835** | **1.071** |
| 2024 holdout | Baseline (value, weight) | 3,535,675 | 0.934 | 1.174 |
| 2024 holdout | Logistics | 3,535,675 | **0.844** | **1.073** |

![Model errors by split](report/figures/current_model_errors.png)

Logistics information lowers 2024 holdout error by 9.7% (log MAE) and 8.6% (log RMSE). The gain is uneven:
log MAE falls 15% for maritime and 10% for air declarations, but land transport (0.981 → 0.995) and the smallest
FOB decile (0.652 → 0.664) get slightly worse. Sparse trade channels gain as well, but they remain the hardest to predict
(log MAE 0.950 vs. 0.842). The full breakdowns are in [results/modeling/](results/modeling/).

### 5.3 Review list (RQ3)

The 2024 scoring run listed **40,019 declarations** across the 12 source months, about 1.1% of the year's ~3.5 million
eligible declarations. That is in line with thresholds set at the 99th percentile. 96% of listed records were compared
at the finest level (HS2 × origin × mode), 1,516 at HS2 × mode and 10 at HS2 alone. November 2024, the
monthly-update demo, has 4,227 listed declarations.

![Review records by 2024 source month](report/figures/current_review_months.png)

Each listed row gives an auditable reason: actual vs. predicted freight, the residual, the threshold and
**excess** (residual minus threshold, which sets the ranking), the comparison level and how many calibration
records support it. Monthly totals are in
[results/review/review_summary_2024-01_2024-12.csv](results/review/review_summary_2024-01_2024-12.csv), and the
individual records are in S3 under `review_list/year=/month=/`.

![Streamlit Review List: November 2024](docs/screenshots/app_review_list.png)

---

## 6. Streamlit demo

| Page | What it shows |
|---|---|
| Home | The published release, its data location and the Airflow flow |
| Cost Overview | Annual freight burden, plus burden, freight per kg, FOB share and sparse flag by HS2, origin country, transport mode or entry point |
| Comparable Groups | One group's declarations, burden, freight per kg, totals and median record burden |
| Review List | Listed declarations for a source month, ranked by excess, with an optional transport-mode filter |
| Model Evaluation | Validation and holdout log MAE and log RMSE for both models |

The sidebar selects the data source:

- **Published dashboard tables** (default) reads the validated release named by `dashboard/current.json`, plus
  individual review records from S3.
- **Live S3 tables** queries the Parquet tables directly with DuckDB.
- **Repository snapshot** reads the CSVs in `results/` and needs no AWS access. In this mode the Review List shows
  monthly totals, not individual declarations.

**On the cluster master** (services bind to `127.0.0.1`):

```bash
bash scripts/start-demo.sh   # Streamlit on 8501, Airflow on 8082; Airflow login in data/airflow/ui-credentials.json
```

Forward ports 8501 and 8082 (VS Code **Ports** panel, or
`ssh -N -L 8501:127.0.0.1:8501 -L 8082:127.0.0.1:8082 ubuntu@<master-public-ip>`), then open
`http://localhost:8501`. Troubleshooting is in [docs/DEMO.md](docs/DEMO.md).

**Offline, without AWS:**

```bash
DASHBOARD_SOURCE=snapshot streamlit run app/Home.py
```

![Streamlit Home](docs/screenshots/app_home.png)

![Streamlit Cost Overview](docs/screenshots/app_cost_overview.png)

![Streamlit Comparable Groups](docs/screenshots/app_comparable_groups.png)

![Streamlit Model Evaluation](docs/screenshots/app_model_evaluation.png)

The Review List page is shown in [section 5.3](#53-review-list-rq3).

---

## 7. Milestone reports

The two mid-project checkpoint reports are kept as self-contained HTML pages:

| Report | File | Contents |
|---|---|---|
| Exploratory data analysis | [eda/report/Colombia_Customs_EDA.html](eda/report/Colombia_Customs_EDA.html) | Data overview and field selection; eight figures on the spread of freight, annual and monthly burden, transport modes, HS2 groups, scale, origin countries and entry points, and channel support |
| Spark cluster usage | [docs/spark_usage_report.html](docs/spark_usage_report.html) | Cluster configuration, the code and Spark applications run on the cluster, task counts per worker from the event logs, Spark master UI and Executors screenshots, outputs, run notes and worker shutdown |

GitHub does not render HTML files. To read a report, open its file on GitHub, click **Download raw file** and open
the download in a browser. In a local clone, open the file directly.

Both reports are snapshots from their checkpoints. The Spark usage report covers the November 27–28 cluster runs.
The results in this README come from the November 29–30 reruns, so a few figures differ slightly (for example,
39,995 listed 2024 review records in the report against 40,019 here).

---

## 8. How to reproduce

There are two levels. The quick check needs no AWS account. The full reproduction reruns the whole pipeline
from the raw course data into **your own** S3 bucket.

| Level | You need | You get |
|---|---|---|
| [8.1 Quick check](#81-quick-check-without-aws) | [uv](https://docs.astral.sh/uv/) and Java 17 | The test suite, and the dashboard on the repository snapshot |
| [8.3 Full reproduction](#83-full-reproduction-into-your-own-bucket) | The same, plus the AWS setup in [8.2](#82-aws-preparation); a Spark cluster is optional | Cleaned data, benchmarks, trained models, the review list and a dashboard release in your bucket, with the dashboard reading them |

**Versions.** Python 3.12, PySpark and Spark 3.5.7, Java 17 (on Ubuntu: `sudo apt install openjdk-17-jre-headless`).
The commands below install Python 3.12 and PySpark 3.5.7 with uv. If `SPARK_HOME` is set, PySpark uses that Spark
installation instead, so point it to Spark 3.5.7 or unset it: another version, such as 4.x, fails when the Spark
session starts.

### 8.1 Quick check without AWS

```bash
git clone https://github.com/yg452-cloud/dsan6000-final-project.git
cd dsan6000-final-project
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt
uv pip install --python .venv/bin/python -e .
source .venv/bin/activate

python -m pytest                                        # runs on a local Spark session, no AWS needed
DASHBOARD_SOURCE=snapshot streamlit run app/Home.py     # dashboard on the CSVs in results/
```

### 8.2 AWS preparation

We ran the pipeline on EC2 in an AWS Academy Learner Lab account.

1. **EC2 (only for a cluster).** We used three t3.large instances: one master and two workers. Put them in one
   security group that allows all traffic between its members (Spark uses random ports), plus SSH (port 22) from
   your IP. The web pages are opened through SSH port forwarding ([section 6](#6-streamlit-demo)).
2. **Credentials.** On the machine that runs the commands (the master), paste the Learner Lab credentials
   (**AWS Details → AWS CLI**) into `~/.aws/credentials`. They expire when the lab session ends, so **update them
   before each run**. Commands and Airflow tasks read the file when they start, but a running Streamlit keeps the
   credentials it first loaded: restart it after an update (`kill "$(cat data/airflow/streamlit.pid)"`, then
   `bash scripts/start-demo.sh`). Alternatively, attach the `LabInstanceProfile` instance profile to that EC2
   instance (**Advanced details → IAM instance profile**), which needs no keys. It is used only when
   `~/.aws/credentials` does not exist, because that file takes priority.
3. **Bucket.** Create an S3 bucket for the outputs in `us-east-1`, then check that the course data is readable
   (AWS CLI, or use the S3 console):

   ```bash
   aws s3 mb s3://<your-bucket> --region us-east-1
   aws s3 ls s3://dsan6000-final/colombia-customs/    # lists the Expo_<year>/ and Impo_<year>/ folders
   ```

### 8.3 Full reproduction into your own bucket

**Step 1. Install** as in 8.1. The first Spark run downloads `hadoop-aws` from Maven. Option A of step 5 also
needs Airflow, in its own environment so that its pinned dependencies do not change the project's:

```bash
uv venv --python 3.12 .venv-airflow
uv pip install --python .venv-airflow/bin/python 'apache-airflow==2.11.0' \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt
```

**Step 2. Point the project at your bucket.** Run `cp .env.example .env` and edit `.env`. Keep comments on
their own lines; a comment after a value becomes part of it.

```bash
# Course data, read-only: keep as is
RAW_URI=s3://dsan6000-final/colombia-customs/
# Every output is written here
CURATED_URI=s3://<your-bucket>/colombia-impo/curated/
AWS_REGION=us-east-1
```

Credentials come from [8.2](#82-aws-preparation); never put them in `.env`. Every stage
writes under `CURATED_URI`: `imports_spark/`, `quality/`, `benchmark/`, `models/`, `predictions/`,
`review/thresholds/`, `review_list/`, `registry/` and `dashboard/` (columns in
[docs/INTERFACES.md](docs/INTERFACES.md)). Small summaries are also rewritten in `results/`, so `git diff results/`
compares your run with ours.

**Step 3. Choose where Spark runs.** Every command defaults to `local[*]`, one machine, where the driver runs all
tasks in a 6 GiB heap (change it with `--driver-memory`). For a standalone cluster, install Java 17 and Spark 3.5.7
(`spark-3.5.7-bin-hadoop3`) on every node, set `SPARK_HOME` and `SPARK_LOCAL_IP` (the node's private IP), and start
the master and workers with the commands in
[docs/SPARK_PIPELINE.md](docs/SPARK_PIPELINE.md#start-the-existing-cluster-after-a-reboot). Then add
`--master spark://<master-private-ip>:7077` to each Spark command below (every `python -m` command except
`build_manifest`).

`scripts/demo-env.sh` sets the executor size (3 GiB, 2 cores) and the driver address, our master's private IP
`172.31.35.102`. On a cluster, replace that IP with yours and start each shell on the master with the line below; on
a single machine, delete the `--conf spark.driver.host=...` part instead, because Airflow (option A) always reads
this file.

```bash
source scripts/demo-env.sh && source .venv/bin/activate   # in this order, so python is the project's
```

**Step 4. Clean the raw data.** The ingest took 10.5 minutes on our two-worker cluster.

```bash
python -m colombia_impo.pipeline.build_manifest     # fix one CSV per month
python -m colombia_impo.pipeline.ingest_spark       # 156 CSVs -> partitioned Parquet with quality flags
python -m colombia_impo.pipeline.quality_report
python -m colombia_impo.pipeline.reconcile
python -m colombia_impo.pipeline.storage_benchmark --months 2024-01 2024-02 2024-03
```

**Step 5. Build the benchmarks, train the models and score the review list.** Choose one option. Only
option A publishes the dashboard release that the default dashboard source reads.

*Option A, Airflow (recommended, 21 minutes on our cluster).* Uses `.venv-airflow` from step 1:

```bash
source scripts/demo-env.sh && source .venv/bin/activate
bash scripts/start-demo.sh        # Airflow scheduler and UI (port 8082), Streamlit (port 8501)
airflow dags unpause colombia_impo_dashboard_pipeline
airflow dags trigger colombia_impo_dashboard_pipeline --conf '{"master": "spark://<master-private-ip>:7077"}'
```

On a single machine, use `--conf '{"master": "local[*]", "driver_memory": "6g"}'`. If `unpause` prints
*No paused DAGs were found* right after the first start, the scheduler has not loaded the DAGs yet: wait a minute
and run it again. Follow the run in the Airflow UI (port 8082, opened as in [section 6](#6-streamlit-demo)). Log in
as `admin` with the password that the first start wrote to `data/airflow/ui-credentials.json`.

*Option B, one module at a time (no dashboard release):*

```bash
python -m colombia_impo.benchmark.build_benchmarks          # RQ1
python -m colombia_impo.modeling.train                      # RQ2: fit both models on 2022
python -m colombia_impo.modeling.evaluate --split validation
python -m colombia_impo.modeling.evaluate --split holdout
python -m colombia_impo.review.calibrate                    # RQ3: thresholds from 2023 residuals
python -m colombia_impo.review.score --year 2024
```

**Step 6 (optional). Run a monthly update** with the frozen models and thresholds from step 5. The study covers
2012–2024, so the demo reprocesses November 2024. Running it again on the same source file skips every Spark task.

```bash
airflow dags unpause colombia_impo_monthly_update
airflow dags trigger colombia_impo_monthly_update --conf '{"month": "2024-11", "force": false, "master": "<as in step 5>"}'
# without Airflow (no publication):
python -m colombia_impo.incremental.update_month --month 2024-11
```

**Step 7. Open the dashboard on your results.** `bash scripts/start-demo.sh` already started it (open it as in
[section 6](#6-streamlit-demo)); otherwise run `streamlit run app/Home.py`. Each data source then needs:

- **Published dashboard tables:** the release from step 5, option A.
- **Live S3 tables:** steps 4 and 5 with either option. Home and Model Evaluation also read the release.
- **Repository snapshot:** nothing.

**Figures and reports.** To redraw the EDA figures and rebuild the final report from your results, see
[eda/figures/README.md](eda/figures/README.md) and [report/README.md](report/README.md).

**Clean up.** Stop or terminate the EC2 instances when you finish. The outputs stay under `CURATED_URI` until you
delete them, for example with `aws s3 rm --recursive s3://<your-bucket>/colombia-impo/`.

---

## 9. Repository layout

```text
configs/             stage parameters (YAML): pipeline, benchmark, modeling, review
src/colombia_impo/
  common/            settings, Spark session with S3A, shared table paths, eligible-sample filter
  pipeline/          manifest, CSV -> Parquet ingest, quality report, reconciliation, storage comparison, Spark evidence
  benchmark/         burden metrics, trends, group comparisons, fixed basket (RQ1)
  modeling/          features, baseline and logistics models, out-of-time evaluation (RQ2)
  review/            threshold calibration and review scoring (RQ3)
  incremental/       monthly update, processing registry, dashboard release publication
dags/                Airflow DAGs: full pipeline with publication, monthly update
app/                 Streamlit dashboard (Home and four pages)
scripts/             demo environment and service start-up
tests/               pytest suite (local Spark)
results/             small CSV/JSON outputs and run evidence used by the app and report
eda/                 EDA milestone report and figures
report/              Quarto source of the final report (rendering: report/README.md)
docs/                runbooks, data dictionary, table interfaces, cloud usage log, Spark usage milestone report
```

| Document | Contents |
|---|---|
| [docs/SPARK_PIPELINE.md](docs/SPARK_PIPELINE.md) | Restarting the cluster after a reboot; running each Spark stage |
| [docs/DEMO.md](docs/DEMO.md) | Airflow and Streamlit runbook, port forwarding, troubleshooting |
| [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) | Every cleaned and derived column |
| [docs/INTERFACES.md](docs/INTERFACES.md) | The S3 tables passed between stages and their columns |
| [docs/CLOUD_USAGE_LOG.md](docs/CLOUD_USAGE_LOG.md) | EC2 cluster sessions and Spark application IDs |
| [docs/spark_usage_report.html](docs/spark_usage_report.html) | Spark usage milestone report (HTML, see [section 7](#7-milestone-reports)) |

---

## 10. Limitations

The benchmarks are descriptive; neither the trends nor the fixed basket identify causal changes in
transport prices. Errors are on the log scale, and predicted dollar freight uses `expm1` without a retransformation-bias
correction. The 2024 holdout has now been viewed, so further tuning needs a new evaluation year. Review listings
have not been validated against confirmed cases. The study scope is 2012–2024. The demo configuration
hard-codes the master's private IP (`172.31.35.102`) in `scripts/demo-env.sh` and in the DAG defaults.
