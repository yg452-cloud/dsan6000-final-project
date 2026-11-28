"""Freight burden metrics shared by the benchmark tables (owner B).

Inputs are eligible records. Burdens are ratios of totals; the record median
is a separate, approximate statistic and must not be substituted for those ratios.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def burden_metrics(df: DataFrame, group_cols: Sequence[str]) -> DataFrame:
    """Aggregate eligible rows by the supplied keys, or return one overall row.

    Return records, FOB, freight and weight totals, overall_burden,
    freight_per_kg and median_record_burden. Empty totals are zero, while
    ratios and the median are null when their denominator or sample is empty.
    The median uses Spark percentile_approx with accuracy 10000 (rank error
    parameter 1/10000); it is an observed quantile, not an interpolated median.
    """
    keys = list(group_cols)
    if len(keys) != len(set(keys)):
        raise ValueError("Grouping columns must be unique")
    totals = df.groupBy(*keys).agg(
        F.count("*").alias("records"),
        *(F.coalesce(F.sum(name), F.lit(0.0)).alias(name)
          for name in ("fob_usd", "freight_usd", "net_weight_kg")),
        # Bounded quantile sketches keep pooled groups feasible on small workers.
        F.percentile_approx(
            F.when(F.col("fob_usd") > 0, F.col("freight_usd") / F.col("fob_usd")),
            0.5, 10000,
        ).alias("median_record_burden"),
    )
    return totals.select(
        *keys, "records", "fob_usd", "freight_usd", "net_weight_kg",
        F.when(F.col("fob_usd") > 0, F.col("freight_usd") / F.col("fob_usd")).alias("overall_burden"),
        F.when(F.col("net_weight_kg") > 0,
               F.col("freight_usd") / F.col("net_weight_kg")).alias("freight_per_kg"),
        "median_record_burden",
    )


def add_coverage(metrics: DataFrame, total_fob_usd: float) -> DataFrame:
    """Add each group's FOB share; an empty population has undefined shares."""
    total = float(total_fob_usd)
    if not math.isfinite(total) or total < 0:
        raise ValueError("Total FOB must be finite and nonnegative")
    share = F.col("fob_usd") / F.lit(total) if total > 0 else F.lit(None).cast("double")
    return metrics.withColumn("fob_share", share)
