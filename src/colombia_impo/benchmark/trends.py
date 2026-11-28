"""Monthly and annual freight burden trends over eligible imports (owner B)."""

from __future__ import annotations

from pyspark.sql import DataFrame

from colombia_impo.benchmark.metrics import burden_metrics


def monthly_trend(df: DataFrame) -> DataFrame:
    """Return one metrics row per declaration year/month, ordered by time."""
    return burden_metrics(df, ["fech_year", "fech_month"]).orderBy("fech_year", "fech_month")


def annual_trend(df: DataFrame) -> DataFrame:
    """Recompute annual metrics from records, rather than averaging months."""
    return burden_metrics(df, ["fech_year"]).orderBy("fech_year")
