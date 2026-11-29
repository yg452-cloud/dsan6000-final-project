# Shared Interfaces

**Purpose:** list every table passed between team members: where it lives, who writes it, who reads it, and its key columns. Check here before reading another member's output or changing your own.

Code version: `src/colombia_impo/common/tables.py`. All tables are Parquet under `CURATED_URI`. Change a table's columns only after telling every reader listed here.

| Table (`tables.py` name) | Location | Writer | Readers | Key columns |
|---|---|---|---|---|
| `IMPORTS` | `imports_spark/year=/month=/` | A | B, C, D | Cleaned declaration fields and three Boolean quality flags. See `DATA_DICTIONARY.md`. |
| `QUALITY_FLAGGED` | `quality/flagged_records/` | A | report | All `IMPORTS` fields plus `flag`, a string naming the reason. A declaration appears once per true flag. |
| `BENCHMARK_MONTHLY` | `benchmark/trend_monthly/` | B | app, report | fech_year, fech_month, metrics |
| `BENCHMARK_ANNUAL` | `benchmark/trend_annual/` | B | app, report | fech_year, metrics |
| `BENCHMARK_GROUPS` | `benchmark/group_burden/level=/` | B | app, review | level, group keys, metrics, fob_share, is_sparse |
| `BENCHMARK_FIXED_BASKET` | `benchmark/fixed_basket/` | B | report | fech_year, fixed_basket_burden, actual_burden, covered_weight |
| `MODEL_BASELINE`, `MODEL_LOGISTICS` | `models/baseline/`, `models/logistics/` | C | review, D | Spark PipelineModel |
| `PREDICTIONS` | `predictions/model=/year=/` | C | review | source_file, fech_year, fech_month, group keys, fob_usd, net_weight_kg, freight_usd, quality flags, label, prediction, residual |
| `REVIEW_THRESHOLDS` | `review/thresholds/` | C | review, D | level, group keys, records, threshold, rule_version |
| `REVIEW_LIST` | `review_list/year=/month=/` | C, D | app | `REVIEW_COLUMNS` in `common/tables.py`, including the string `transport_mode` for filtering |
| `REGISTRY` | `registry/` | D | D | Source URI and ETag, source month, attempt timestamps, status, counts and rule version |

"metrics" = records, fob_usd, freight_usd, net_weight_kg, overall_burden, freight_per_kg, median_record_burden (definitions in `benchmark/metrics.py`).

The full ingest adds the flag schema to all monthly partitions. For month-level updates, `pipeline.ingest_spark --months YYYY-MM` replaces the selected partitions and writes their row counts to `results/pipeline/ingest_spark_log.csv`. Use `common.sample.eligible()` for benchmark and modeling inputs.


## Benchmark calculation contract

B's `build_all(imports)` returns the four `BENCHMARK_*` DataFrames. It applies
`common.sample.eligible()` and does not write data or stop the caller's Spark
session. Trend tables use declaration dates (`fech_year`, `fech_month`), not source
partitions. Group tables are pooled over the eligible study period and include
all grouping columns, with nulls for columns not used at that `level`.

`overall_burden` and `freight_per_kg` are ratios of sums. `median_record_burden`
is Spark's approximate 50th percentile of individual freight/FOB ratios, using
`percentile_approx(..., 0.5, 10000)`. Its rank-error parameter is 1/10000; it is
not a relative value error bound or an interpolated even-sample median. Zero denominators produce
null ratios. `fob_share` is a fraction of the total eligible FOB within each
level; `is_sparse` uses the configured record threshold.

`fixed_basket_burden` is the weighted mean of group burdens, using base-year FOB
weights renormalized over groups observed in the target year. `covered_weight`
is the sum of the original base weights represented in that year. No overlap
produces a null fixed burden and coverage zero. `actual_burden` always includes
all eligible groups in the year, including groups absent from the base year.
The CLI requires a nonempty base year and refreshes the complete benchmark tables.


## Modeling and review contract

The label is `log1p(freight_usd)`; `prediction` and `residual = label - prediction` are on the
same log scale. `modeling.dataset.split_by_year` applies `common.sample.eligible()` and splits by
declaration year (`fech_year`): 2022 train, 2023 validation, 2024 holdout (`configs/modeling.yaml`).
Both saved models are full `PipelineModel`s, preprocessing included. The baseline uses
`log_fob` and `log_weight`; the logistics model adds the categorical features in the config.
Categories unseen in training map to an "unknown" level, and a small ridge (`reg_param`) keeps
their predictions finite and near the average.

`evaluate --split validation|holdout` rewrites only that split's `model=/year=` partitions of
`PREDICTIONS`. A sparse channel is an `hs2 × origin_country × transport_mode` combination with
fewer than 30 training-year records.

`REVIEW_THRESHOLDS` holds the residual quantile (`threshold_quantile`) per comparable group for
every `group_fallback` level, fitted on the logistics predictions for `calibration_years`. `level`
names the keys joined by `+` (e.g. `hs2+transport_mode`); keys unused at a level are null. Groups
below `min_group_records` are left out.

`review.score.score_months(spark, settings, [(year, month), ...])` scores the given **source**
months of `IMPORTS` (the `year=/month=` partitions that `ingest_spark --months` rewrites) with the
frozen logistics model and thresholds, overwrites those `REVIEW_LIST` partitions and returns the
number of rows listed. It never retrains and fails if the stored `rule_version` differs from
`configs/review.yaml`. Each record takes the finest fallback level that has a threshold; records
with none are not listed. A record is listed when `residual > threshold`. `REVIEW_LIST` columns:
`source_file`, `year`, `month`, `hs2`, `origin_country`, `transport_mode`, `freight_usd`,
`predicted_freight_usd` (`expm1(prediction)`), `residual`, `threshold`, `level`, `group_records`,
the three quality flags, and `rule_version`. A listed record is one to review, not a fraud label.

## Monthly update and dashboard

D selects the current monthly CSV with A's manifest rules. Each attempt replaces
the source partition in `IMPORTS`, rebuilds B's four tables from all curated
imports, then applies C's frozen logistics model and threshold table to eligible
declarations in that source partition. `configs/review.yaml` and the published
thresholds must carry the same rule version.

D calls `review.score.score_months(spark, settings, [(year, month)])` and records its
returned count. An empty result replaces that month's old review rows. The app
displays group keys and ranks records by residual minus threshold.

Registry files contain one immutable event each. `source_uri`, `etag`, `status`,
`rule_version` and `message` are strings. `year`, `month`, `input_rows` and
`output_rows` are integers. The counts measure cleaned declarations and published
review rows respectively. `started_at` identifies the attempt in UTC ISO 8601.
`finished_at` is empty for a start and populated for success or failure. Only
the latest successful attempt for the same URI and ETag permits a skip. Use
`--force` to rescore the same source under new rules.
