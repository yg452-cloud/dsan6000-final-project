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

Transport codes follow the [DANE IMPO VIATRANS dictionary](https://microdatos.dane.gov.co/index.php/catalog/473/variable/F10/V390?name=VIATRANS).
