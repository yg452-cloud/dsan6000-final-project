"""Tests for modeling.dataset (owner C)."""

import math

import pytest

from colombia_impo.modeling.dataset import add_model_columns, split_by_year

SCHEMA = "fech_year int, fech_month int, net_weight_kg double, fob_usd double, freight_usd double"
PARAMS = {"train_years": [2022], "validation_years": [2023], "holdout_years": [2024]}


def test_add_model_columns_uses_log1p_freight(spark) -> None:
    """freight_usd 0.0 -> label 0.0; freight_usd e-1 -> label 1.0."""
    data = spark.createDataFrame(
        [(2022, 3, 1.0, 1.0, 0.0), (2022, 11, math.e - 1, math.e - 1, math.e - 1)], SCHEMA
    )
    rows = add_model_columns(data).orderBy("fech_month").collect()
    assert rows[0].label == pytest.approx(0.0)
    assert rows[1].label == pytest.approx(1.0)
    assert rows[1].log_fob == pytest.approx(1.0)
    assert rows[1].log_weight == pytest.approx(1.0)
    assert [row.month_label for row in rows] == ["3", "11"]


def test_add_model_columns_keeps_input_columns_and_drops_nothing(spark) -> None:
    data = spark.createDataFrame([(2022, 1, 2.0, 3.0, 4.0)], SCHEMA)
    out = add_model_columns(data)
    assert set(data.columns) <= set(out.columns)
    assert {"label", "log_fob", "log_weight", "month_label"} <= set(out.columns)
    assert "label" not in data.columns  # input frame is not mutated


def test_split_by_year_has_no_overlap(spark) -> None:
    """Rows from 2022, 2023, 2024 land in train, validation and holdout respectively."""
    data = spark.createDataFrame(
        [(year, 1, 1.0, 1.0, 1.0) for year in (2021, 2022, 2022, 2023, 2024)], SCHEMA
    )
    split = split_by_year(data, PARAMS)
    assert [r.fech_year for r in split.train.collect()] == [2022, 2022]
    assert [r.fech_year for r in split.validation.collect()] == [2023]
    assert [r.fech_year for r in split.holdout.collect()] == [2024]


def test_split_by_year_keeps_only_eligible_rows(spark) -> None:
    data = spark.createDataFrame(
        [(2022, 1, 1.0, 1.0, 1.0), (2022, 1, 1.0, 1.0, 0.0), (2022, 13, 1.0, 1.0, 1.0)], SCHEMA
    )
    assert split_by_year(data, PARAMS).train.count() == 1


@pytest.mark.parametrize(
    "params",
    [
        {"train_years": [2022], "validation_years": [2022], "holdout_years": [2024]},
        {"train_years": [2022], "validation_years": [2023]},
        {"train_years": [], "validation_years": [2023], "holdout_years": [2024]},
    ],
)
def test_split_by_year_rejects_bad_year_config(spark, params) -> None:
    data = spark.createDataFrame([(2022, 1, 1.0, 1.0, 1.0)], SCHEMA)
    with pytest.raises(ValueError):
        split_by_year(data, params)
