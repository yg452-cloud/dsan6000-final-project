"""Freight burden metrics used by every benchmark table.

Owner: B | Proposal step: 4 (research question 1)
Definitions (state the one used in every chart):
  overall_burden       = sum(freight_usd) / sum(fob_usd)
  freight_per_kg       = sum(freight_usd) / sum(net_weight_kg)
  median_record_burden = median of freight_usd / fob_usd per record
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def burden_metrics(df: DataFrame, group_cols: Sequence[str]) -> DataFrame:
    """Aggregate eligible records by `group_cols`.

    Output columns: *group_cols, records, fob_usd, freight_usd, net_weight_kg,
    overall_burden, freight_per_kg, median_record_burden.
    An empty `group_cols` returns one overall row.
    """
    raise NotImplementedError("B: burden_metrics")


def add_coverage(metrics: DataFrame, total_fob_usd: float) -> DataFrame:
    """Add fob_share = fob_usd / total_fob_usd so readers see how much value each group covers."""
    raise NotImplementedError("B: add_coverage")
