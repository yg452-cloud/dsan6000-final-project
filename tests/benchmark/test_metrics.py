"""Tests for B's metric definitions, including empty inputs."""

import pytest

from colombia_impo.benchmark.metrics import add_coverage, burden_metrics


SCHEMA = "category string, freight_usd double, fob_usd double, net_weight_kg double"


def test_overall_burden_is_ratio_of_sums_not_mean_of_ratios(spark):
    data = spark.createDataFrame([("a", 1.0, 10.0, 2.0), ("b", 90.0, 100.0, 8.0)], SCHEMA)
    row = burden_metrics(data, []).first()
    assert row.records == 2
    assert row.overall_burden == pytest.approx(91 / 110)
    assert row.median_record_burden == pytest.approx(0.1)  # Spark returns the lower observed median.
    assert row.freight_per_kg == pytest.approx(9.1)


def test_add_coverage_shares_sum_to_one(spark):
    data = spark.createDataFrame([("a", 1.0, 10.0, 2.0), ("b", 90.0, 100.0, 8.0)], SCHEMA)
    rows = add_coverage(burden_metrics(data, ["category"]), 110.0).collect()
    assert sum(row.fob_share for row in rows) == pytest.approx(1.0)


def test_empty_metrics_have_zero_totals_and_undefined_ratios(spark):
    row = burden_metrics(spark.createDataFrame([], SCHEMA), []).first()
    assert (row.records, row.fob_usd, row.freight_usd, row.net_weight_kg) == (0, 0, 0, 0)
    assert row.overall_burden is row.freight_per_kg is row.median_record_burden is None


def test_zero_denominators_and_invalid_coverage(spark):
    metrics = burden_metrics(spark.createDataFrame([("a", 1.0, 0.0, 0.0)], SCHEMA), [])
    assert add_coverage(metrics, 0).first().fob_share is None
    assert metrics.first().overall_burden is None
    for total in [-1, float("inf"), float("nan")]:
        with pytest.raises(ValueError):
            add_coverage(metrics, total)


def test_large_sample_quantile_has_bounded_rank_error(spark):
    data = spark.range(100000, numPartitions=4).selectExpr(
        "'a' AS category", "cast(id + 1 AS double) AS freight_usd",
        "1.0 AS fob_usd", "1.0 AS net_weight_kg",
    )
    row = burden_metrics(data, []).first()
    # accuracy=10000 bounds rank error, rather than relative error in dollars.
    assert 49990 <= row.median_record_burden <= 50011
    assert row.overall_burden == pytest.approx(50000.5)
