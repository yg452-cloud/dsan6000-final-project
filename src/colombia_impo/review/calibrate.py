"""Residual thresholds per comparable group, fitted on the calibration year.

Owner: C with B | Proposal step: 7
Reads: PREDICTIONS for calibration_years (configs/review.yaml), logistics model only
Writes: REVIEW_THRESHOLDS on S3 (with rule_version)
Run: python -m colombia_impo.review.calibrate
High freight alone is not an anomaly: thresholds are on the residual within comparable records.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def group_thresholds(predictions: DataFrame, group_cols: Sequence[str],
                     quantile: float, min_records: int) -> DataFrame:
    """Columns: *group_cols, records, threshold (residual quantile); only groups with records >= min_records."""
    raise NotImplementedError("C: group_thresholds")


def thresholds_with_fallback(predictions: DataFrame, fallback: Sequence[Sequence[str]],
                             quantile: float, min_records: int, rule_version: str) -> DataFrame:
    """Union of group_thresholds for every fallback level, with columns level and rule_version."""
    raise NotImplementedError("C: thresholds_with_fallback")


def main() -> int:
    """Read calibration predictions and review params, write thresholds; return exit code."""
    raise NotImplementedError("C: calibrate.main")


if __name__ == "__main__":
    raise SystemExit(main())
