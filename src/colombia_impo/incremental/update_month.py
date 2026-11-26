"""Process one new month end to end; re-running a month must not duplicate rows.

Owner: D | Proposal step: 8 (demo: treat 2024-11 as the newly arrived file)
Steps: check registry -> clean month -> overwrite that partition -> refresh benchmarks
       -> score with the frozen model -> refresh review list -> register success
Run: python -m colombia_impo.incremental.update_month --month 2024-11 [--force]
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

from colombia_impo.common.config import Settings
from colombia_impo.incremental.registry import RegistryEntry


def find_new_months(manifest: pd.DataFrame, registry: pd.DataFrame) -> list[tuple[int, int]]:
    """(year, month) pairs in the manifest whose (s3_uri, etag) is not processed successfully."""
    raise NotImplementedError("D: find_new_months")


def clean_month(spark: SparkSession, settings: Settings, year: int, month: int) -> int:
    """Run the ingest for one month (dynamic partition overwrite); return rows written."""
    raise NotImplementedError("D: clean_month")


def refresh_benchmarks(spark: SparkSession, settings: Settings) -> None:
    """Rebuild benchmark tables with benchmark.build_benchmarks.build_all."""
    raise NotImplementedError("D: refresh_benchmarks")


def score_month(spark: SparkSession, settings: Settings, year: int, month: int) -> int:
    """Score the month with review.score and overwrite its REVIEW_LIST partition; return rows listed."""
    raise NotImplementedError("D: score_month")


def process_month(spark: SparkSession, settings: Settings, year: int, month: int) -> RegistryEntry:
    """Run the steps above in order, append "started" then "success" or "failed" registry entries."""
    raise NotImplementedError("D: process_month")


def main() -> int:
    """Parse --month YYYY-MM and --force, run process_month; return exit code."""
    raise NotImplementedError("D: update_month.main")


if __name__ == "__main__":
    raise SystemExit(main())
