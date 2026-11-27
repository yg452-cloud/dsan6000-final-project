"""Tests for reconcile (owner A)."""

import pandas as pd

from colombia_impo.pipeline.reconcile import compare_totals


def test_compare_totals_matches_identical_months() -> None:
    raw = pd.DataFrame(
        [(2024, 1, 5, 100.0), (2024, 2, 2, 0.0)], columns=["year", "month", "raw_rows", "raw_fob_usd"]
    )
    parquet = pd.DataFrame(
        [(2024, 1, 5, 100.00000001), (2024, 2, 2, 0.0)], columns=["year", "month", "parquet_rows", "parquet_fob_usd"]
    )
    actual = compare_totals(raw, parquet)
    assert actual["is_match"].tolist() == [True, True]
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
    assert actual.loc[1, "rows_diff"] == -1
    assert actual.loc[3, "fob_rel_diff"] == float("inf")
