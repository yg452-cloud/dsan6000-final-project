"""DuckDB queries over published results. The repository snapshot includes B's benchmarks and C's review summary."""

from __future__ import annotations

import os
import json
from io import BytesIO

import boto3
from botocore.exceptions import BotoCoreError, ClientError
import duckdb
import pandas as pd
import streamlit as st

from colombia_impo.common.config import PROJECT_ROOT, load_settings, split_s3_uri
from colombia_impo.common.tables import BENCHMARK_ANNUAL, BENCHMARK_GROUPS, REVIEW_LIST, table_uri

GROUP_LEVELS = ("hs2", "origin_country", "transport_mode", "entry_code")
SOURCES = {"published": "Published dashboard tables", "s3": "Live S3 tables", "snapshot": "Repository snapshot"}
GLOBS = {BENCHMARK_ANNUAL: "*.parquet", BENCHMARK_GROUPS: "level=*/*.parquet",
         REVIEW_LIST: "year=*/month=*/*.parquet"}


def data_source() -> str:
    default = st.session_state.get("dashboard_source", os.getenv("DASHBOARD_SOURCE", "published"))
    choices = list(SOURCES)
    source = st.sidebar.radio("Data source", choices, index=choices.index(default),
                              format_func=SOURCES.get)
    st.session_state.dashboard_source = source
    if st.sidebar.button("Refresh data"):
        for loader in (load_annual_trend, load_group_burden, load_review_list, load_review_summary,
                       load_model_errors, published_manifest):
            loader.clear()
    return source


@st.cache_data(ttl=60)
def published_manifest() -> dict:
    settings = load_settings()
    bucket, prefix = split_s3_uri(settings.curated_uri)
    client = boto3.client("s3", region_name=settings.aws_region)
    try:
        return json.loads(client.get_object(Bucket=bucket, Key=prefix + "dashboard/current.json")["Body"].read())
    except (BotoCoreError, ClientError) as error:
        raise OSError("No readable dashboard release. Check the Airflow publication run and S3 access.") from error


def published_csv(name: str, **kwargs) -> pd.DataFrame:
    settings = load_settings()
    bucket, prefix = split_s3_uri(published_manifest()["release_uri"])
    try:
        payload = boto3.client("s3", region_name=settings.aws_region).get_object(
            Bucket=bucket, Key=prefix + name)["Body"].read()
    except (BotoCoreError, ClientError) as error:
        raise OSError(f"Could not read published table {name}") from error
    return pd.read_csv(BytesIO(payload), **kwargs)


@st.cache_data(ttl=60)
def load_model_errors(split: str, source: str = "published") -> pd.DataFrame:
    if split not in ("validation", "holdout"):
        raise ValueError(f"Unknown split: {split}")
    name = f"modeling/errors_{split}_overall.csv"
    if source == "snapshot":
        return pd.read_csv(PROJECT_ROOT / "results" / name)
    return published_csv(name)


def _query(table: str, source: str, sql: str, values: tuple = ()) -> pd.DataFrame:
    with duckdb.connect() as db:
        if source == "published":
            files = {BENCHMARK_ANNUAL: "trend_annual.csv", BENCHMARK_GROUPS: "group_burden.csv"}
            options = {"dtype": {key: "str" for key in GROUP_LEVELS}} if table == BENCHMARK_GROUPS else {}
            frame = published_csv("benchmark/" + files[table], **options)
            db.register("published_table", frame)
            return db.execute(sql.format(reader="published_table"), list(values)).df()
        elif source == "snapshot":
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
def load_review_summary(year: int, month: int, source: str = "snapshot") -> pd.DataFrame:
    """Published cluster counts and freight totals by fallback level for one month."""
    name = "review/review_summary_2024-01_2024-12.csv"
    if source == "published":
        rows = published_csv(name)
        return rows.loc[(rows.year == year) & (rows.month == month),
                        ["level", "listed", "freight_usd"]].sort_values("listed", ascending=False)
    path = PROJECT_ROOT / "results" / name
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
