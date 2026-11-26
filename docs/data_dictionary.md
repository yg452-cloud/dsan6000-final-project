# Data Dictionary: `IMPORTS`

**Purpose:** explain every column of the cleaned import table: its raw field, type, unit or code system, and meaning. Check here when a column is unclear.

Owner: A. One row per customs declaration record from the monthly Impo CSVs, 2012-2024.

| Column | Raw field | Type | Unit / code system | Meaning |
|---|---|---|---|---|
| year, month | source folder | int, string | — | Partition keys from the file's folder (`Impo_2024/01_Enero`) |
| fech_year, fech_month | FECH | int | — | Declaration year and month (FECH `2401` = 2024-01); used for analysis |
| origin_country | PAISGEN | string, 3 chars | ALADI code | Country of origin (leading zeros kept) |
| dispatch_country | PAISPRO | string, 3 chars | ALADI code | Country the goods came from; not the same as origin |
| transport_mode | VIATRANS | string | DANE mode code | 1 maritime, 3 road, 4 air, ... (confirm code 3 against the DANE dictionary) |
| entry_code | CODLUIN | string | DANE code | Entry point (customs location) |
| entry_name | LUIN | string | — | Entry point name |
| exporter_city | CUIDAEXP | string | — | Exporter city, free text |
| hs2 | NABAN | string, 2 chars | HS | First two digits of the tariff code |
| net_weight_kg | PNK | double | kg | Net weight |
| fob_usd | VAFODO | double | USD | FOB value |
| freight_usd | FLETE | double | USD | Declared freight |
| source_file | — | string | s3:// URI | Raw CSV the row came from |

Planned quality flags (added by A to `ingest_spark.py`): `flag_nonpositive_value`, `flag_invalid_month`, `flag_placeholder_freight` (rule in `configs/pipeline.yaml`).
