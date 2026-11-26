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


@dataclass(frozen=True)
class Split:
    train: DataFrame
    validation: DataFrame
    holdout: DataFrame


def add_model_columns(df: DataFrame) -> DataFrame:
    """Add label (log1p freight), log_fob, log_weight and month_label (fech_month as a string)."""
    raise NotImplementedError("C: add_model_columns")


def split_by_year(df: DataFrame, params: Mapping[str, Any]) -> Split:
    """Split eligible rows by fech_year using train_years / validation_years / holdout_years."""
    raise NotImplementedError("C: split_by_year")
