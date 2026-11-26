"""Build a core-field Parquet table from the 2012-2024 monthly import CSVs.

The raw files come in three layouts (quoted comma, unquoted comma, semicolon with
decimal commas), with UTF-8, UTF-8-with-BOM, Latin-1 or mixed encodings. Every file is read as
text, headers are normalised, and numbers are parsed with one shared rule.

Usage: .venv/bin/python eda/ingest_core.py
Output: eda/cache/core.parquet and eda/cache/ingest_log.csv
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
CACHE_DIR = PROJECT_ROOT / "eda" / "cache"
CORE_PARQUET = CACHE_DIR / "core.parquet"
INGEST_LOG = CACHE_DIR / "ingest_log.csv"
TEMP_DIR = CACHE_DIR / "tmp"

FIRST_YEAR = 2012
LAST_YEAR = 2024
SENTINEL_LIMIT = 1e300  # 1.79769e+308 is used as a missing-value placeholder

TEXT_FIELDS = ["FECH", "PAISGEN", "PAISPRO", "VIATRANS", "NABAN", "CODLUIN", "LUIN", "CUIDAEXP"]
NUMERIC_FIELDS = ["PNK", "VAFODO", "FLETE"]
REQUIRED_FIELDS = TEXT_FIELDS + NUMERIC_FIELDS

# Numeric text -> DOUBLE. A comma marks a decimal-comma value whose dots are thousands
# separators; otherwise the value is read as written. Placeholders become NULL.
PARSE_MACRO = f"""
CREATE OR REPLACE MACRO parse_num(x) AS (
  CASE
    WHEN x IS NULL OR trim(x) IN ('', '-') THEN NULL
    WHEN strpos(x, ',') > 0
      THEN try_cast(replace(replace(trim(x), '.', ''), ',', '.') AS DOUBLE)
    ELSE try_cast(trim(x) AS DOUBLE)
  END
);
CREATE OR REPLACE MACRO clean_num(x) AS (
  CASE WHEN abs(parse_num(x)) > {SENTINEL_LIMIT} THEN NULL ELSE parse_num(x) END
);
"""


def normalise_header(name: str) -> str:
    """Strip BOM bytes, quotes and spaces so every layout shares one header."""
    return re.sub(r"[^A-Z0-9]", "", name.upper())


def detect_delimiter(path: Path) -> str:
    with path.open("rb") as handle:
        first_line = handle.readline().decode("latin-1")
    return ";" if first_line.count(";") > first_line.count(",") else ","


def utf8_source(path: Path) -> tuple[Path, bool]:
    """Return a UTF-8 readable path for DuckDB and whether it is a temporary copy.

    Most files are UTF-8 (some with BOM); others are Latin-1 or mix both. Files
    that are not valid UTF-8 are transcoded with replacement characters, which
    only affects free-text fields such as city names.
    """
    raw = path.read_bytes()
    try:
        raw.decode("utf-8")
        return path, False
    except UnicodeDecodeError:
        TEMP_DIR.mkdir(parents=True, exist_ok=True)
        temp_path = TEMP_DIR / f"{path.parent.parent.name}_{path.name}"
        temp_path.write_text(raw.decode("utf-8", errors="replace"), encoding="utf-8")
        return temp_path, True


def list_source_files() -> list[Path]:
    files = []
    for year in range(FIRST_YEAR, LAST_YEAR + 1):
        year_files = sorted((DATA_DIR / f"Impo_{year}").glob("*/*.csv"))
        if len(year_files) != 12:
            raise ValueError(f"Expected 12 monthly files for {year}, found {len(year_files)}")
        files.extend(year_files)
    return files


def read_file_sql(path: Path, delimiter: str) -> str:
    return (
        f"read_csv('{path}', delim='{delimiter}', quote='\"', header=true, "
        "all_varchar=true, ignore_errors=true, "
        "store_rejects=true, rejects_table='rejects', rejects_scan='reject_scans')"
    )


def select_core_sql(con: duckdb.DuckDBPyConnection, source_sql: str, path: Path) -> str:
    columns = con.sql(f"SELECT * FROM {source_sql} LIMIT 0").columns
    by_name = {normalise_header(c): c for c in columns}
    missing = [f for f in REQUIRED_FIELDS if f not in by_name]
    if missing:
        raise ValueError(f"{path}: missing columns {missing}")

    def col(field: str) -> str:
        return '"' + by_name[field].replace('"', '""') + '"'

    rel_path = path.relative_to(PROJECT_ROOT).as_posix()
    return f"""
      SELECT
        2000 + try_cast(substr(trim({col('FECH')}), 1, 2) AS INTEGER) AS year,
        try_cast(substr(trim({col('FECH')}), 3, 2) AS INTEGER) AS month,
        lpad(trim({col('PAISGEN')}), 3, '0') AS origin_country,
        lpad(trim({col('PAISPRO')}), 3, '0') AS dispatch_country,
        trim({col('VIATRANS')}) AS transport_mode,
        upper(trim({col('CODLUIN')})) AS entry_code,
        upper(trim({col('LUIN')})) AS entry_name,
        upper(trim({col('CUIDAEXP')})) AS exporter_city,
        substr(lpad(trim({col('NABAN')}), 10, '0'), 1, 2) AS hs2,
        clean_num({col('PNK')}) AS net_weight_kg,
        clean_num({col('VAFODO')}) AS fob_usd,
        clean_num({col('FLETE')}) AS freight_usd,
        '{rel_path}' AS source_file
      FROM {source_sql}
    """


def build_core_table() -> pd.DataFrame:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(PARSE_MACRO)
    log_rows = []
    for index, path in enumerate(list_source_files()):
        delimiter = detect_delimiter(path)
        readable_path, is_temp = utf8_source(path)
        try:
            source_sql = read_file_sql(readable_path, delimiter)
            select_sql = select_core_sql(con, source_sql, path)
            verb = "CREATE TABLE core AS" if index == 0 else "INSERT INTO core"
            con.execute(f"{verb} {select_sql}")
        finally:
            if is_temp:
                readable_path.unlink()
        # The rejects table is rebuilt by each scan, so it holds this file's rejects only.
        rejected = con.execute("SELECT count(*) FROM rejects").fetchone()[0]
        loaded = con.execute(
            f"SELECT count(*) FROM core WHERE source_file = '{path.relative_to(PROJECT_ROOT).as_posix()}'"
        ).fetchone()[0]
        log_rows.append({"file": str(path.relative_to(DATA_DIR)), "delimiter": delimiter, "transcoded": is_temp,
                         "rows_loaded": loaded, "rows_rejected": rejected})
        print(f"{path.relative_to(DATA_DIR)}: {loaded:,} rows, {rejected} rejected", flush=True)
    con.execute(f"COPY core TO '{CORE_PARQUET}' (FORMAT parquet, COMPRESSION zstd)")
    log = pd.DataFrame(log_rows)
    log.to_csv(INGEST_LOG, index=False)
    return log


if __name__ == "__main__":
    try:
        summary = build_core_table()
    except (ValueError, duckdb.Error) as error:
        print(f"Ingest failed: {error}", file=sys.stderr)
        sys.exit(1)
    print(f"Total rows: {summary.rows_loaded.sum():,}; rejected: {summary.rows_rejected.sum():,}")
