"""Check that raw CSVs and the cleaned Parquet agree month by month.

Owner: A | Proposal step: 3 (acceptance: rows, months and FOB totals match)
Reads: results/pipeline/impo_manifest.csv, raw CSVs on RAW_URI, IMPORTS
Writes: results/pipeline/reconciliation.csv
Run: python -m colombia_impo.pipeline.reconcile
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

FOB_RELATIVE_TOLERANCE = 1e-9


def raw_month_totals(spark: SparkSession, manifest: pd.DataFrame) -> pd.DataFrame:
    """Per manifest month: raw data rows (header excluded) and FOB total parsed with the same rule
    as ingest_spark.clean_num. Columns: year, month, raw_rows, raw_fob_usd.
    """
    raise NotImplementedError("A: raw_month_totals")


def parquet_month_totals(spark: SparkSession, imports_uri: str) -> pd.DataFrame:
    """Per partition of the cleaned Parquet. Columns: year, month, parquet_rows, parquet_fob_usd."""
    raise NotImplementedError("A: parquet_month_totals")


def compare_totals(raw: pd.DataFrame, parquet: pd.DataFrame,
                   fob_tolerance: float = FOB_RELATIVE_TOLERANCE) -> pd.DataFrame:
    """Join on (year, month) and return all months with columns rows_diff, fob_rel_diff, is_match.

    A month missing on either side is a mismatch. Rows dropped as malformed must be explained in
    the report, not hidden.
    """
    raise NotImplementedError("A: compare_totals")


def main() -> int:
    """Write results/pipeline/reconciliation.csv; return 0 if every month matches, else 2."""
    raise NotImplementedError("A: reconcile.main")


if __name__ == "__main__":
    raise SystemExit(main())
