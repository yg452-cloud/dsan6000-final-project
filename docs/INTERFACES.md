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
| `PREDICTIONS` | `predictions/model=/year=/` | C | review | label, prediction, residual |
| `REVIEW_THRESHOLDS` | `review/thresholds/` | C | review, D | level, group keys, records, threshold, rule_version |
| `REVIEW_LIST` | `review_list/year=/month=/` | C, D | app | see `review/score.py` |
| `REGISTRY` | `registry/` | D | D | see `incremental/registry.py` |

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
