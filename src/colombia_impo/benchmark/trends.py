"""Monthly and annual freight burden trends.

Owner: B | Proposal step: 4, layer 1 (trends)
Reads: eligible IMPORTS rows
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def monthly_trend(df: DataFrame) -> DataFrame:
    """burden_metrics by (fech_year, fech_month), ordered by time."""
    raise NotImplementedError("B: monthly_trend")


def annual_trend(df: DataFrame) -> DataFrame:
    """burden_metrics by fech_year; should reproduce the proposal's 2019-2024 overall burdens."""
    raise NotImplementedError("B: annual_trend")
