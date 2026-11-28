"""Tests for modeling.evaluate (owner C)."""

import math

import pytest

from colombia_impo.modeling.evaluate import (
    add_size_bucket,
    add_sparse_channel,
    error_metrics,
    predict,
)
from colombia_impo.modeling.train import train_models

PRED_SCHEMA = "model string, transport_mode string, residual double"
TRAIN_SCHEMA = "hs2 string, log_fob double, log_weight double, label double"
PARAMS = {
    "numeric_features": ["log_fob", "log_weight"],
    "categorical_features": ["hs2"],
    "regression": {"max_iter": 100, "reg_param": 0.0, "elastic_net_param": 0.0},
}


def test_error_metrics_on_known_residuals(spark) -> None:
    """Residuals 1 and -3 -> log_mae 2.0 and log_rmse sqrt(5)."""
    data = spark.createDataFrame([("logistics", "1", 1.0), ("logistics", "1", -3.0)], PRED_SCHEMA)
    row = error_metrics(data).first()
    assert (row.model, row.records) == ("logistics", 2)
    assert row.log_mae == pytest.approx(2.0)
    assert row.log_rmse == pytest.approx(math.sqrt(5))


def test_error_metrics_by_group_keeps_models_apart(spark) -> None:
    data = spark.createDataFrame(
        [("baseline", "1", 2.0), ("logistics", "1", 1.0), ("logistics", "4", 0.0)], PRED_SCHEMA
    )
    rows = error_metrics(data, ["transport_mode"]).collect()
    assert rows[0].asDict() == {"model": "baseline", "transport_mode": "1", "records": 1,
                                "log_mae": 2.0, "log_rmse": 2.0}
    assert [(r.model, r.transport_mode) for r in rows] == [
        ("baseline", "1"), ("logistics", "1"), ("logistics", "4")]


def test_predict_adds_prediction_residual_and_model(spark) -> None:
    rows = [(hs2, float(f), 1.0, 1 + 2.0 * f) for hs2 in ("01", "02") for f in range(1, 5)]
    train = spark.createDataFrame(rows, TRAIN_SCHEMA)
    model = train_models(train, PARAMS)["logistics"]
    out = predict(model, train, "logistics")
    assert set(train.columns) | {"prediction", "residual", "model"} == set(out.columns)
    for row in out.collect():
        assert row.model == "logistics"
        assert row.residual == pytest.approx(row.label - row.prediction)
        assert row.residual == pytest.approx(0.0, abs=1e-6)


def test_add_size_bucket_splits_into_equal_groups(spark) -> None:
    data = spark.createDataFrame([(float(v),) for v in range(1, 101)], "fob_usd double")
    counts = {r.size_bucket: r["count"] for r in add_size_bucket(data, 10).groupBy("size_bucket").count().collect()}
    assert sorted(counts) == list(range(1, 11))
    assert all(8 <= count <= 12 for count in counts.values())  # approximate quantile cut-offs


def test_add_sparse_channel_uses_training_counts(spark) -> None:
    schema = "hs2 string, transport_mode string"
    train = spark.createDataFrame([("01", "1")] * 3 + [("02", "1")], schema)
    scored = spark.createDataFrame([("01", "1"), ("02", "1"), ("99", "1")], schema)
    out = add_sparse_channel(scored, train, ["hs2", "transport_mode"], min_train_records=2)
    flags = {r.hs2: r.sparse_channel for r in out.collect()}
    assert flags == {"01": False, "02": True, "99": True}  # unseen channel counts as sparse
    assert out.count() == scored.count()
