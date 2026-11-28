"""Tests for composition changes, incomplete baskets and missing categories."""

import pytest

from colombia_impo.benchmark.fixed_basket import base_weights, fixed_basket_burden


SCHEMA = "fech_year int, hs2 string, freight_usd double, fob_usd double"


def test_base_weights_sum_to_one(spark):
    data = spark.createDataFrame([(2019, "84", 10., 100.), (2019, "85", 60., 300.),
                                 (2024, "84", 900., 1000.)], SCHEMA)
    weights = {r.hs2: r.weight for r in base_weights(data, 2019, ["hs2"]).collect()}
    assert weights == pytest.approx({"84": 0.25, "85": 0.75})


def test_fixed_basket_ignores_mix_change(spark):
    data = spark.createDataFrame([(2019, "84", 10., 100.), (2019, "85", 60., 300.),
                                 (2024, "84", 30., 300.), (2024, "85", 20., 100.)], SCHEMA)
    rows = fixed_basket_burden(data, base_weights(data, 2019, ["hs2"]), ["hs2"]).collect()
    assert [r.fixed_basket_burden for r in rows] == pytest.approx([0.175, 0.175])
    assert [r.actual_burden for r in rows] == pytest.approx([0.175, 0.125])
    assert [r.covered_weight for r in rows] == pytest.approx([1, 1])


def test_missing_groups_report_coverage_without_treating_missing_as_zero(spark):
    data = spark.createDataFrame([(2019, "84", 10., 100.), (2019, "85", 60., 300.),
                                 (2023, "84", 20., 100.), (2024, "90", 90., 100.)], SCHEMA)
    rows = {r.fech_year: r for r in fixed_basket_burden(
        data, base_weights(data, 2019, ["hs2"]), ["hs2"]).collect()}
    assert rows[2023].covered_weight == pytest.approx(0.25)
    assert rows[2023].fixed_basket_burden == pytest.approx(0.2)
    assert rows[2024].covered_weight == 0
    assert rows[2024].fixed_basket_burden is None
    assert rows[2024].actual_burden == pytest.approx(0.9)


def test_null_category_is_retained_in_the_basket(spark):
    data = spark.createDataFrame([(2019, None, 10., 100.), (2024, None, 20., 100.)], SCHEMA)
    row = fixed_basket_burden(data, base_weights(data, 2019, ["hs2"]), ["hs2"]).collect()[1]
    assert row.covered_weight == pytest.approx(1)
    assert row.fixed_basket_burden == pytest.approx(0.2)


def test_missing_base_year_has_no_weights(spark):
    data = spark.createDataFrame([(2024, "84", 10., 100.)], SCHEMA)
    assert base_weights(data, 2019, ["hs2"]).isEmpty()
