"""Fixed-composition burden: separates "import mix changed" from "same goods cost more".

Owner: B | Proposal step: 4, layer 3 (fixed basket)
Method: weights = each (HS2 x mode) group's share of base-year FOB; each year's fixed-basket
burden = sum over groups present in that year and the base year of weight x group burden.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def base_weights(df: DataFrame, base_year: int, keys: Sequence[str]) -> DataFrame:
    """Columns: *keys, weight (sums to 1 over the base year's groups)."""
    raise NotImplementedError("B: base_weights")


def fixed_basket_burden(df: DataFrame, weights: DataFrame, keys: Sequence[str]) -> DataFrame:
    """One row per year: fech_year, fixed_basket_burden, actual_burden, covered_weight.

    covered_weight is the share of base weights whose group also appears in that year.
    """
    raise NotImplementedError("B: fixed_basket_burden")
