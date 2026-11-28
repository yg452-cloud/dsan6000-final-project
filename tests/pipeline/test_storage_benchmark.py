"""Tests for storage_benchmark (owner A)."""

import pytest
from pyspark.sql import SparkSession

from colombia_impo.pipeline.storage_benchmark import BenchmarkResult, check_annual_burden, time_query


def test_time_query_returns_rows_and_positive_seconds(spark: SparkSession) -> None:
    source = spark.createDataFrame(
        [(2023, 10.0, 100.0), (2023, 30.0, 100.0), (2024, 5.0, 10.0), (2025, 30.0, 0.0)],
        "year int, freight_usd double, fob_usd double",
    )
    result = time_query(source, "csv", months=4)
    assert (result.storage, result.months, result.rows) == ("csv", 4, 3)
    assert result.seconds > 0
    assert result.annual_burden == ((2023, 0.2), (2024, 0.5), (2025, None))


def test_check_annual_burden_requires_equal_results() -> None:
    csv = BenchmarkResult("csv", 1, 1.0, 1, ((2024, 0.2),))
    check_annual_burden(csv, BenchmarkResult("parquet", 1, 1.0, 1, ((2024, 0.20000000001),)))
    with pytest.raises(ValueError, match="differs for 2024"):
        check_annual_burden(csv, BenchmarkResult("parquet", 1, 1.0, 1, ((2024, 0.5),)))
