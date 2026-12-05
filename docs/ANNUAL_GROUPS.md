# Optional annual group analysis

This extends the pooled comparisons with declaration-year × group metrics.
It is independent of `build_benchmarks` and is not called by either existing
Airflow DAG. No changes to C, D, the app, the four benchmark tables or
`build_all(imports)` are required.

## Run

Use the existing project environment, AWS credential chain and Spark cluster.
Point `--input` at the current, corrected `imports_spark/` Parquet, not raw CSVs
or an older pre-HS2-fix output. The default input is
`CURATED_URI/imports_spark/`.

```bash
python -m colombia_impo.benchmark.group_compare \
  --master spark://<master-private-ip>:7077 \
  --input s3://<readable-bucket>/<prefix>/imports_spark/ \
  --event-log-dir file:///tmp/annual-group-events \
  --plot
```

Create the event-log directory first if using that option. The command does not
create EC2 resources, train models, change the registry or write S3 tables.
It scans the eligible imports with Spark and collects only group-year summaries.
Read-only access to the input is sufficient; all outputs are local. Running it
on EC2 still consumes the existing cluster's time and storage budget.

Outputs default to `results/annual_groups/`:

- `annual_group_burden.csv`: every observed group-year, with existing burden
  metrics, `fech_year`, `level`, grouping keys, `fob_share` and `is_sparse`.
- `selected_groups.csv`: fixed groups selected by pooled FOB, their pooled
  record counts and FOB shares, and number of observed years.
- `run_summary.json`: input URI, application ID, sample count, years and rules.
- With `--plot`, PNG/SVG figures for each grouping level: annual burden above,
  annual FOB share below. The default is five groups per level; `--top-groups`
  only changes presentation, never the full CSV or sample.

Use a separate `--output-dir` to keep several runs. Existing result directories
are protected against accidental overwrites. CSV readers must specify string
code dtypes (e.g. `dtype={"hs2": str, "origin_country": str}`) to preserve zeros.

## Interpretation

- Eligibility and metric formulas are shared with the existing benchmarks.
  The median remains approximate, using accuracy 10000.
- FOB shares sum to one **within each year and level**, not across years.
- Sparse support uses each group's **annual** count and the configured
  `min_group_records`; pooled support is not substituted for annual support.
- Top groups are fixed by pooled FOB over the complete eligible study period,
  including later years. This is a retrospective descriptive selection, not an
  out-of-time prediction exercise. The same groups appear throughout each plot.
- Missing group-years and sparse burdens appear as gaps, not fabricated zeros.
  Raw codes retain their source meanings; historical code compatibility still
  needs interpretation. The figures are associations, not causal effects.
- Per-year burden and trade-share paths do not by themselves identify an exact
  within/between-group decomposition. Do not label the largest visual changes as
  proven drivers of the aggregate trend without an explicit decomposition.

## Validation and status

```bash
python -m pytest tests/benchmark/test_group_compare.py -q
```

Tests include annual shares and support, shared eligibility, missing groups,
leading-zero preservation, stable pooled APIs and a complete local CLI/plot run.
The full-data run completed on 2026-12-05 using commit
`b2f32f40f02a93c3c0d868c51d45921b19ebb2a5`. It read 41,520,203 curated
records across 2012–2024, retained 41,380,303 eligible records, and produced
4,602 group-year rows plus four PNG/SVG figure pairs in
`results/annual_groups/`. The annual analysis took 206.7 seconds; event logs
confirm successful tasks on both worker hosts. Both temporary EC2 workers
were subsequently verified terminated; the existing master was retained.

The run used an isolated copy of the existing curated input. July 2023 was
re-ingested there with the current parser to repair malformed HS2 codes;
original curated inputs and existing benchmark outputs were not overwritten.
See `input_provenance.json` for the input paths and source identity,
`execution.json` and executor CSVs for execution evidence, and
`ec2_cleanup.json` for worker termination evidence.

Independent validation passed 51 checks, including metric formulas, annual
shares, sparse support, unique group-years, and reconciliation against all
existing annual and pooled benchmark totals. Executed benchmark source hashes
also match the local source. See `validation.json` for the checks. The figures
show descriptive differences across groups; they do not establish causality
or statistical significance.
