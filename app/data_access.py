"""Read summary tables for the app. Never reads raw data or full IMPORTS.

Owner: D | Proposal: query prototype (cost overview, comparable groups, review list)
Uses DuckDB over S3 Parquet with the local AWS credentials; cache results with st.cache_data.
"""

from __future__ import annotations

import pandas as pd


def load_annual_trend() -> pd.DataFrame:
    """BENCHMARK_ANNUAL as a DataFrame."""
    raise NotImplementedError("D: load_annual_trend")


def load_group_burden(level: str) -> pd.DataFrame:
    """Rows of BENCHMARK_GROUPS for one level, e.g. "hs2"."""
    raise NotImplementedError("D: load_group_burden")


def load_review_list(year: int, month: int, transport_mode: str | None = None) -> pd.DataFrame:
    """REVIEW_LIST rows for one month, optionally one transport mode, sorted by residual - threshold."""
    raise NotImplementedError("D: load_review_list")
