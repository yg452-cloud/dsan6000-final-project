# Data Dictionary: `IMPORTS`

**Purpose:** explain every column of the cleaned import table: its raw field, type, unit or code system, and meaning. Check here when a column is unclear.

Owner: A. One row per customs declaration record from the monthly Impo CSVs, 2012-2024.

| Column | Raw field | Type | Unit / code system | Meaning |
|---|---|---|---|---|
| year, month | source folder | int, int in the Spark Parquet reader | — | Partition keys from the file's folder (`Impo_2024/01_Enero`). The writer uses two digits in `month=MM`. |
| fech_year, fech_month | FECH | int | — | Declaration year and month (FECH `2401` = 2024-01); used for analysis |
| origin_country | PAISGEN | string, 3 chars | ALADI code | Country of origin (leading zeros kept) |
| dispatch_country | PAISPRO | string, 3 chars | ALADI code | Country the goods came from; not the same as origin |
| transport_mode | VIATRANS | string | DANE mode code | 1 maritime, 2 rail, 3 land transport, 4 air, 5 mail, 6 multimodal, 7 fixed installations, 8 inland waterways, 9 other |
| entry_code | CODLUIN | string | DANE code | Entry point (customs location) |
| entry_name | LUIN | string | — | Entry point name |
| exporter_city | CUIDAEXP | string | — | Exporter city, free text |
| hs2 | NABAN | string, 2 chars | HS | First two digits of the tariff code |
| net_weight_kg | PNK | double | kg | Net weight |
| fob_usd | VAFODO | double | USD | FOB value |
| freight_usd | FLETE | double | USD | Declared freight |
| source_file | — | string | s3:// URI | Raw CSV the row came from |
| flag_nonpositive_value | PNK, VAFODO, FLETE | boolean | — | At least one of the parsed net weight, FOB value or freight charge is missing, zero or negative |
| flag_invalid_month | FECH | boolean | — | The parsed declaration month is missing or outside 1–12 |
| flag_placeholder_freight | FLETE | boolean | — | A parsed freight charge is at or below `placeholder_freight_max_usd` in `configs/pipeline.yaml` |

The quality flags can overlap. The shared analysis filter in `common/sample.py` applies the declaration-date and positive-value rules. A positive freight charge can meet those rules and still carry the placeholder flag.

The current analysis sample requires `fech_year` in 2012–2024, `fech_month` in
1–12, and strictly positive `net_weight_kg`, `fob_usd` and `freight_usd`. It does
not independently remove all placeholder-flagged records or require every
categorical key to be present. In the verified run, 41,520,203 rows were retained
by cleaning and 41,380,303 met this analysis definition. Counts and flags are
recorded in `results/pipeline/full_clean_run.json` and the B/C/D audit.

The partition values are discovered from directory names. Spark reads them as
integers; other readers can infer zero-padded `month=01` as a string. Cast year
and month explicitly when comparing across readers. Keep country, HS2, mode and
entry codes as strings when reading CSV summaries to preserve leading zeros.

## Derived outputs

| Field | Meaning / unit |
|---|---|
| `records` | Number of eligible declarations in the reported group |
| `overall_burden` | Sum of freight divided by sum of FOB; a fraction, displayed as a percentage |
| `freight_per_kg` | Sum of freight divided by sum of net weight, USD/kg |
| `median_record_burden` | Approximate median of individual freight/FOB ratios |
| `fob_share` | Group FOB divided by total eligible FOB within the same grouping level |
| `is_sparse` | Whether a benchmark group has fewer than 30 records under the current config |
| `fixed_basket_burden` | Weighted mean of HS2 × mode burdens using 2019 FOB weights, renormalized over observed base groups |
| `covered_weight` | Sum of base-year weights represented in the target year |
| `label` | `log1p(freight_usd)` |
| `log_fob`, `log_weight` | `log1p(fob_usd)` and `log1p(net_weight_kg)` |
| `prediction`, `residual` | Predicted log freight and `label - prediction` |
| `log_mae`, `log_rmse` | Mean absolute error and root mean squared error on the log1p freight scale |
| `threshold` | 2023 logistics-residual 99th percentile for a supported comparable group |
| `level`, `group_records` | Keys defining the selected fallback group and its calibration support |
| `predicted_freight_usd` | `expm1(prediction)`; direct inverse transform, without a mean-bias correction |
| `excess` | Dashboard expression `residual - threshold`, on the log scale |
| `listed` | Count of review records in a source month and fallback level |
| `rule_version` | Review configuration version; `v1` for the verified run |

Benchmark/model years refer to declaration dates. Review-list `year`/`month`
refer to source partitions. A threshold percentile does not guarantee a fixed
future listing rate. A listed record is a lead for manual review, not a fraud
label. Full table and publication contracts are in [INTERFACES.md](INTERFACES.md).

Transport codes follow the [DANE IMPO VIATRANS dictionary](https://microdatos.dane.gov.co/index.php/catalog/473/variable/F10/V390?name=VIATRANS).
