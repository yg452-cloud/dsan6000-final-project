"""Residual thresholds per comparable group, fitted on the calibration year.

Owner: C with B | Proposal step: 7
Reads: PREDICTIONS for calibration_years (configs/review.yaml), logistics model only
Writes: REVIEW_THRESHOLDS on S3 (with rule_version); results/review/thresholds.csv
Run: python -m colombia_impo.review.calibrate
High freight alone is not an anomaly: thresholds are on the residual within comparable records.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from functools import reduce
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from colombia_impo.common.config import PROJECT_ROOT, load_settings
from colombia_impo.common.params import load_params
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import PREDICTIONS, REVIEW_THRESHOLDS, table_uri

REVIEW_MODEL = "logistics"
QUANTILE_ACCURACY = 10000  # same percentile_approx accuracy as benchmark/metrics.py
OUTPUT_DIR = PROJECT_ROOT / "results" / "review"


def level_name(group_cols: Sequence[str]) -> str:
    """Name of a fallback level, e.g. ["hs2", "transport_mode"] -> "hs2+transport_mode"."""
    return "+".join(group_cols)


def fallback_keys(fallback: Sequence[Sequence[str]]) -> list[str]:
    """Every grouping column used by any level, in first-seen order."""
    return list(dict.fromkeys(col for level in fallback for col in level))


def group_thresholds(predictions: DataFrame, group_cols: Sequence[str],
                     quantile: float, min_records: int) -> DataFrame:
    """Columns: *group_cols, records, threshold (residual quantile); only groups with records >= min_records."""
    keys = list(group_cols)
    has_keys = reduce(lambda acc, col: acc & F.col(col).isNotNull(), keys, F.lit(True))
    return (
        predictions.where(has_keys).groupBy(*keys)
        .agg(F.count(F.lit(1)).alias("records"),
             F.percentile_approx("residual", quantile, QUANTILE_ACCURACY).alias("threshold"))
        .where(F.col("records") >= min_records)
        .orderBy(*keys)
    )


def thresholds_with_fallback(predictions: DataFrame, fallback: Sequence[Sequence[str]],
                             quantile: float, min_records: int, rule_version: str) -> DataFrame:
    """Union of group_thresholds for every fallback level, with columns level and rule_version.

    Columns: level, every fallback key (null where the level does not use it), records,
    threshold, rule_version.
    """
    _check_params(fallback, quantile, min_records)
    all_keys = fallback_keys(fallback)
    levels = []
    for group_cols in fallback:
        table = group_thresholds(predictions, group_cols, quantile, min_records)
        levels.append(table.select(
            F.lit(level_name(group_cols)).alias("level"),
            *[(F.col(col) if col in group_cols else F.lit(None).cast("string")).alias(col) for col in all_keys],
            "records", "threshold", F.lit(rule_version).alias("rule_version"),
        ))
    return reduce(DataFrame.unionByName, levels)


def _check_params(fallback: Sequence[Sequence[str]], quantile: float, min_records: int) -> None:
    if not fallback or any(not level for level in fallback):
        raise ValueError("group_fallback needs at least one non-empty level")
    if not 0 < quantile < 1:
        raise ValueError(f"threshold_quantile must be between 0 and 1, got {quantile}")
    if min_records < 1:
        raise ValueError(f"min_group_records must be at least 1, got {min_records}")


def thresholds_from_params(predictions: DataFrame, params: Mapping[str, Any]) -> DataFrame:
    return thresholds_with_fallback(
        predictions, params["group_fallback"], float(params["threshold_quantile"]),
        int(params["min_group_records"]), str(params["rule_version"]),
    )


def main() -> int:
    """Read calibration predictions and review params, write thresholds; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--event-log-dir", help="retain Spark execution evidence")
    args = parser.parse_args()

    settings = load_settings()
    params = load_params("review")
    spark = build_spark("colombia-impo-calibrate", args.master, settings.aws_region,
                        args.event_log_dir, args.driver_memory)
    try:
        years = [int(year) for year in params["calibration_years"]]
        predictions = spark.read.parquet(to_s3a(table_uri(settings, PREDICTIONS))).where(
            (F.col("model") == REVIEW_MODEL) & F.col("year").isin(years)
        )
        if predictions.isEmpty():
            raise ValueError(f"no {REVIEW_MODEL} predictions for {years}; run evaluate --split validation first")
        thresholds = thresholds_from_params(predictions, params).cache()
        # A few thousand thresholds fit in one file; avoid small S3 commit operations.
        thresholds.coalesce(1).write.mode("overwrite").parquet(to_s3a(table_uri(settings, REVIEW_THRESHOLDS)))
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        local = OUTPUT_DIR / "thresholds.csv"
        thresholds.toPandas().to_csv(local, index=False)
        print(f"{REVIEW_THRESHOLDS} -> {local.relative_to(PROJECT_ROOT)}", flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
