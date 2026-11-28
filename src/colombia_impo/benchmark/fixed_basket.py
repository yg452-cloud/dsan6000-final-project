"""Fixed-base composition sensitivity analysis over eligible imports (owner B).

Weights use base-year FOB shares. In a year with missing base groups, divide
by covered_weight and report that coverage; missing groups are not zero-cost
imports. This is a descriptive reweighting, not a transport-price index.
"""

from __future__ import annotations

from collections.abc import Sequence
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def base_weights(df: DataFrame, base_year: int, keys: Sequence[str]) -> DataFrame:
    """Return group keys and weight, summing to one over valid base-year FOB.

    A missing base year produces an empty table and is rejected by the CLI.
    """
    columns = list(keys)
    if not columns or len(set(columns)) != len(columns) or "fech_year" in columns:
        raise ValueError("Basket keys must be nonempty, unique and exclude fech_year")
    grouped = df.where(F.col("fech_year") == base_year).groupBy(*columns).agg(
        F.sum("fob_usd").alias("_base_fob")
    ).where(F.col("_base_fob") > 0)
    total = F.sum("_base_fob").over(Window.partitionBy())
    return grouped.select(*columns, (F.col("_base_fob") / total).alias("weight"))


def fixed_basket_burden(df: DataFrame, weights: DataFrame, keys: Sequence[str]) -> DataFrame:
    """Return year, fixed_basket_burden, actual_burden and covered_weight.

    Actual burden uses all eligible groups. Fixed burden uses only matched
    base groups and renormalizes their weights. Years with no overlap have
    covered_weight zero and a null fixed burden. Null keys match null keys.
    """
    columns = list(keys)
    if not columns or len(set(columns)) != len(columns) or "fech_year" in columns:
        raise ValueError("Basket keys must be nonempty, unique and exclude fech_year")
    groups = df.groupBy("fech_year", *columns).agg(
        F.sum("freight_usd").alias("_freight"), F.sum("fob_usd").alias("_fob")
    )
    actual = groups.groupBy("fech_year").agg(
        (F.sum("_freight") / F.sum("_fob")).alias("actual_burden")
    )
    current, base = groups.alias("current"), weights.alias("base")
    condition = reduce(lambda left, right: left & right,
                       (current[key].eqNullSafe(base[key]) for key in columns))
    matched = current.join(base, condition, "inner").select(
        current["fech_year"], base["weight"],
        (current["_freight"] / current["_fob"]).alias("_burden"),
    )
    partial = matched.groupBy("fech_year").agg(
        F.sum(F.col("weight") * F.col("_burden")).alias("_weighted"),
        F.sum("weight").alias("covered_weight"),
    )
    joined = actual.join(partial, "fech_year", "left")
    return joined.select(
        "fech_year",
        F.when(F.col("covered_weight") > 0,
               F.col("_weighted") / F.col("covered_weight")).alias("fixed_basket_burden"),
        "actual_burden", F.coalesce(F.col("covered_weight"), F.lit(0.0)).alias("covered_weight"),
    ).orderBy("fech_year")
