"""Score records with the frozen model and thresholds; output the review list.

Owner: C | Proposal step: 7
Reads: MODEL_LOGISTICS, REVIEW_THRESHOLDS, IMPORTS for the months to score
Writes: REVIEW_LIST on S3, partitioned by year/month
Run: python -m colombia_impo.review.score --months 2024-11
Output is a list of records to review, not a fraud label.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def assign_thresholds(predictions: DataFrame, thresholds: DataFrame,
                      fallback: Sequence[Sequence[str]]) -> DataFrame:
    """Attach the first fallback level whose group exists: adds level, group_records, threshold."""
    raise NotImplementedError("C: assign_thresholds")


def review_list(scored: DataFrame) -> DataFrame:
    """Keep residual > threshold. Columns: source_file, year, month, freight_usd, predicted_freight_usd,
    residual, threshold, level, group_records, quality flags, rule_version.
    """
    raise NotImplementedError("C: review_list")


def main() -> int:
    """Score --months, write REVIEW_LIST partitions; return exit code."""
    raise NotImplementedError("C: score.main")


if __name__ == "__main__":
    raise SystemExit(main())
