"""Product and logistics comparisons with coverage and sparse flags (owner B)."""

from __future__ import annotations

from collections.abc import Sequence
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from colombia_impo.benchmark.metrics import burden_metrics


def group_burden(df: DataFrame, level: Sequence[str], min_records: int) -> DataFrame:
    """Aggregate a nonempty grouping and add FOB coverage and support flags.

    Null category values remain an explicit group, so coverage includes every
    eligible record rather than silently discarding missing category codes.
    """
    keys = list(level)
    if not keys:
        raise ValueError("A comparison level must contain at least one column")
    if min_records < 1:
        raise ValueError("min_records must be positive")
    metrics = burden_metrics(df, keys)
    # Sum the small grouped result instead of launching another raw-data scan.
    total = F.sum("fob_usd").over(Window.partitionBy())
    return metrics.withColumn(
        "fob_share", F.when(total > 0, F.col("fob_usd") / total)
    ).withColumn("is_sparse", F.col("records") < min_records).orderBy(*keys)


def all_group_tables(df: DataFrame, levels: Sequence[Sequence[str]], min_records: int) -> DataFrame:
    """Union configured levels, labeling each with its '+'-joined key names."""
    selected = [list(level) for level in levels]
    if not selected or len({tuple(level) for level in selected}) != len(selected):
        raise ValueError("Provide at least one comparison level, without duplicates")
    frames = [group_burden(df, keys, min_records).withColumn("level", F.lit("+".join(keys)))
              for keys in selected]
    combined = reduce(lambda left, right: left.unionByName(right, allowMissingColumns=True), frames)
    return combined.orderBy("level", *dict.fromkeys(key for keys in selected for key in keys))
