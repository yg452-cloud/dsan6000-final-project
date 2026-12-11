"""Tests for the shared eligible-sample filter."""

from pyspark.sql import SparkSession

from colombia_impo.common.sample import eligible

COLUMNS = "fech_year int, fech_month int, net_weight_kg double, fob_usd double, freight_usd double"


def test_eligible_keeps_only_valid_positive_study_rows(spark: SparkSession) -> None:
    rows = [
        (2024, 1, 10.0, 100.0, 5.0),   # kept
        (2024, 13, 10.0, 100.0, 5.0),  # invalid month
        (2025, 1, 10.0, 100.0, 5.0),   # outside study years
        (2024, 1, 0.0, 100.0, 5.0),    # zero weight
        (2024, 1, 10.0, None, 5.0),    # missing FOB
        (2024, 1, 10.0, 100.0, -1.0),  # negative freight
    ]
    result = eligible(spark.createDataFrame(rows, COLUMNS)).collect()
    assert [(r.fech_year, r.fech_month) for r in result] == [(2024, 1)]
