"""Per-month quality flag counts and a list of flagged records.

Owner: A | Proposal step: 2 (format and quality flags)
Reads: IMPORTS (needs the flag_* columns added to ingest_spark.py first)
Writes: results/pipeline/quality_by_month.csv, QUALITY_FLAGGED on S3
Run: python -m colombia_impo.pipeline.quality_report [--master spark://<ip>:7077]
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def flag_counts_by_month(df: DataFrame) -> DataFrame:
    """Return one row per (year, month): rows, then one count column per QUALITY_FLAG_COLUMNS entry.

    Example output columns: year, month, rows, flag_nonpositive_value, flag_invalid_month,
    flag_placeholder_freight.
    """
    raise NotImplementedError("A: flag_counts_by_month")


def flagged_records(df: DataFrame, limit_per_flag: int = 1000) -> DataFrame:
    """Return up to `limit_per_flag` records per flag, with a `flag` column naming the reason.

    Keep source_file so each record can be traced back to its CSV.
    """
    raise NotImplementedError("A: flagged_records")


def main() -> int:
    """Read IMPORTS, write the monthly CSV locally and the flagged records to S3; return exit code."""
    raise NotImplementedError("A: quality_report.main")


if __name__ == "__main__":
    raise SystemExit(main())
