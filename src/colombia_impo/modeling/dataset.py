"""Model inputs and the year-based train / validation / holdout split.

Owner: C | Proposal step: 5
Target: label = log1p(freight_usd). Never use CIF or any field derived from freight as input.
Years come from configs/modeling.yaml; 2024 is a fixed, already-viewed holdout: do not tune on it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from colombia_impo.common.sample import eligible

SPLIT_KEYS = ("train_years", "validation_years", "holdout_years")


@dataclass(frozen=True)
class Split:
    train: DataFrame
    validation: DataFrame
    holdout: DataFrame


def add_model_columns(df: DataFrame) -> DataFrame:
    """Add label (log1p freight), log_fob, log_weight and month_label (fech_month as a string)."""
    return df.withColumns({
        "label": F.log1p(F.col("freight_usd")),
        "log_fob": F.log1p(F.col("fob_usd")),
        "log_weight": F.log1p(F.col("net_weight_kg")),
        "month_label": F.col("fech_month").cast("string"),
    })


def split_by_year(df: DataFrame, params: Mapping[str, Any]) -> Split:
    """Split eligible rows by fech_year using train_years / validation_years / holdout_years."""
    years = _split_years(params)
    rows = eligible(df)
    train, validation, holdout = (rows.where(F.col("fech_year").isin(list(years[key]))) for key in SPLIT_KEYS)
    return Split(train=train, validation=validation, holdout=holdout)


def _split_years(params: Mapping[str, Any]) -> dict[str, tuple[int, ...]]:
    """Read the three year lists from params; fail fast if any is missing, empty or overlapping."""
    missing = [key for key in SPLIT_KEYS if key not in params]
    if missing:
        raise ValueError(f"modeling params missing {missing}")
    years = {key: tuple(int(year) for year in params[key]) for key in SPLIT_KEYS}
    empty = [key for key, values in years.items() if not values]
    if empty:
        raise ValueError(f"modeling params have empty year lists: {empty}")
    all_years = [year for values in years.values() for year in values]
    if len(all_years) != len(set(all_years)):
        raise ValueError(f"train / validation / holdout years overlap: {years}")
    return years
