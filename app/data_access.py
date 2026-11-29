"""DuckDB queries over published results. The repository snapshot includes B's benchmarks and C's review summary."""

from __future__ import annotations

import os

import duckdb
import pandas as pd
import streamlit as st

from colombia_impo.common.config import PROJECT_ROOT, load_settings
from colombia_impo.common.tables import BENCHMARK_ANNUAL, BENCHMARK_GROUPS, REVIEW_LIST, table_uri

GROUP_LEVELS = ("hs2", "origin_country", "transport_mode", "entry_code")
SOURCES = {"s3": "Live S3 tables", "snapshot": "Repository snapshot"}
GLOBS = {BENCHMARK_ANNUAL: "*.parquet", BENCHMARK_GROUPS: "level=*/*.parquet",
         REVIEW_LIST: "year=*/month=*/*.parquet"}


def data_source() -> str:
    default = st.session_state.get("dashboard_source", os.getenv("DASHBOARD_SOURCE", "s3"))
    choices = list(SOURCES)
    source = st.sidebar.radio("Data source", choices, index=choices.index(default),
                              format_func=SOURCES.get)
    st.session_state.dashboard_source = source
    if st.sidebar.button("Refresh data"):
        for loader in (load_annual_trend, load_group_burden, load_review_list, load_review_summary):
            loader.clear()
    return source


def _query(table: str, source: str, sql: str, values: tuple = ()) -> pd.DataFrame:
    with duckdb.connect() as db:
        if source == "snapshot":
            files = {BENCHMARK_ANNUAL: "trend_annual.csv", BENCHMARK_GROUPS: "group_burden.csv"}
            path = str(PROJECT_ROOT / "results" / "benchmark" / files[table])
            reader = "read_csv(?)"
            if table == BENCHMARK_GROUPS:
                reader = """read_csv(?, types={'hs2':'VARCHAR','origin_country':'VARCHAR',
                                               'entry_code':'VARCHAR','transport_mode':'VARCHAR'})"""
        elif source == "s3":
            settings = load_settings()
            path = table_uri(settings, table) + GLOBS[table]
            if path.startswith("s3://"):
                db.execute("CREATE SECRET (TYPE s3, PROVIDER credential_chain, REGION ?)",
                           [settings.aws_region])
            reader = "read_parquet(?, hive_partitioning=true)"
        else:
            raise ValueError(f"Unknown dashboard source {source!r}")
        return db.execute(sql.format(reader=reader), [path, *values]).df()


@st.cache_data(ttl=60)
def load_annual_trend(source: str = "s3") -> pd.DataFrame:
    return _query(BENCHMARK_ANNUAL, source, "SELECT * FROM {reader} ORDER BY fech_year")


@st.cache_data(ttl=60)
def load_group_burden(level: str, source: str = "s3") -> pd.DataFrame:
    if level not in GROUP_LEVELS:
        raise ValueError(f"Unknown grouping level {level!r}")
    return _query(BENCHMARK_GROUPS, source,
                  "SELECT * FROM {reader} WHERE level = ? ORDER BY records DESC", (level,))


@st.cache_data(ttl=60)
def load_review_summary(year: int, month: int) -> pd.DataFrame:
    """Published cluster counts and freight totals by fallback level for one month."""
    path = PROJECT_ROOT / "results/review/review_summary_2024-01_2024-12.csv"
    with duckdb.connect() as db:
        return db.execute("""SELECT level, listed, freight_usd FROM read_csv(?)
                             WHERE year = ? AND month = ? ORDER BY listed DESC""",
                          [str(path), year, month]).df()


@st.cache_data(ttl=60)
def load_review_list(year: int, month: int, transport_mode: str | None = None) -> pd.DataFrame:
    sql = """SELECT freight_usd, predicted_freight_usd, residual, threshold,
                    residual - threshold AS excess, level, group_records, hs2, origin_country, transport_mode,
                    rule_version, source_file, flag_nonpositive_value, flag_invalid_month,
                    flag_placeholder_freight
             FROM {reader} WHERE year = ? AND month = ?"""
    values = (year, month)
    if transport_mode is not None:
        sql += " AND transport_mode = ?"
        values += (transport_mode,)
    return _query(REVIEW_LIST, "s3", sql + " ORDER BY excess DESC, source_file", values)
