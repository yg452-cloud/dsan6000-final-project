"""Tests for reconcile (owner A)."""

from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

from colombia_impo.pipeline.reconcile import compare_totals, parquet_month_totals


def test_compare_totals_matches_identical_months() -> None:
    raw = pd.DataFrame(
        [(2024, 1, 5, 100.0), (2024, 2, 2, 0.0)], columns=["year", "month", "raw_rows", "raw_fob_usd"]
    )
    parquet = pd.DataFrame(
        [(2024, 1, 5, 100.00000001), (2024, 2, 2, 0.0)], columns=["year", "month", "parquet_rows", "parquet_fob_usd"]
    )
    actual = compare_totals(raw, parquet)
    assert actual["is_match"].tolist() == [True, True]
    assert actual["is_reconciled"].tolist() == [True, True]
    assert actual["rows_diff"].tolist() == [0, 0]


def test_compare_totals_flags_missing_and_different_months() -> None:
    raw = pd.DataFrame(
        [(2024, 1, 5, 100.0), (2024, 2, 4, 200.0), (2024, 4, 7, 0.0)],
        columns=["year", "month", "raw_rows", "raw_fob_usd"],
    )
    parquet = pd.DataFrame(
        [(2024, 2, 3, 200.0), (2024, 3, 11, 3.0), (2024, 4, 7, 1.0)],
        columns=["year", "month", "parquet_rows", "parquet_fob_usd"],
    )
    actual = compare_totals(raw, parquet)
    assert actual["month"].tolist() == [1, 2, 3, 4]
    assert actual["is_match"].tolist() == [False, False, False, False]
    assert actual["is_reconciled"].tolist() == [False, False, False, False]
    assert actual.loc[1, "rows_diff"] == -1
    assert actual.loc[3, "fob_rel_diff"] == float("inf")


def test_compare_totals_accounts_for_malformed_rows_and_keeps_raw_differences() -> None:
    raw = pd.DataFrame(
        [(2022, 5, 10, 100.0, 2, 10.0, 90.0), (2022, 6, 10, 100.0, 2, 10.0, 90.0)],
        columns=["year", "month", "raw_rows", "raw_fob_usd", "malformed_rows", "malformed_fob_usd", "accepted_fob_usd"],
    )
    parquet = pd.DataFrame(
        [(2022, 5, 8, 90.0), (2022, 6, 8, 89.0)],
        columns=["year", "month", "parquet_rows", "parquet_fob_usd"],
    )
    actual = compare_totals(raw, parquet)
    assert actual["rows_diff"].tolist() == [-2, -2]
    assert actual["is_match"].tolist() == [False, False]
    assert actual["accepted_rows_diff"].tolist() == [0, 0]
    assert actual["is_reconciled"].tolist() == [True, False]


def test_parquet_month_totals_keeps_empty_partitions_and_they_reconcile(spark: SparkSession, tmp_path: Path) -> None:
    """2024-02 was written as an empty partition; 2024-03 was never written."""
    schema = "fob_usd double"
    spark.createDataFrame([(25.0,)], schema).write.parquet(str(tmp_path / "curated/year=2024/month=01"))
    spark.createDataFrame([], schema).write.parquet(str(tmp_path / "curated/year=2024/month=02"))

    parquet = parquet_month_totals(spark, str(tmp_path / "curated"), ["2024-01", "2024-02", "2024-03"])
    assert [tuple(row) for row in parquet.itertuples(index=False)] == [(2024, 1, 1, 25.0), (2024, 2, 0, 0.0)]

    raw = pd.DataFrame(
        [(2024, 1, 1, 25.0), (2024, 2, 0, 0.0), (2024, 3, 0, 0.0)],
        columns=["year", "month", "raw_rows", "raw_fob_usd"],
    )
    actual = compare_totals(raw, parquet)
    assert actual["is_reconciled"].tolist() == [True, True, False]  # processed-but-empty vs never processed
