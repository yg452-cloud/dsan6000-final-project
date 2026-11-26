"""Freight burden by product, country, transport mode and entry point, with support.

Owner: B | Proposal step: 4, layer 2 (group comparisons)
Levels and the sparse threshold come from configs/benchmark.yaml.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def group_burden(df: DataFrame, level: Sequence[str], min_records: int) -> DataFrame:
    """burden_metrics by `level` plus fob_share and is_sparse (records < min_records)."""
    raise NotImplementedError("B: group_burden")


def all_group_tables(df: DataFrame, levels: Sequence[Sequence[str]], min_records: int) -> DataFrame:
    """Union of group_burden for every level, with a `level` column such as "hs2" or "hs2+transport_mode"."""
    raise NotImplementedError("B: all_group_tables")
