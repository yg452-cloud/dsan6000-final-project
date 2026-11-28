"""Tests for modeling.features (owner C)."""

import pytest
from pyspark.ml import Pipeline

from colombia_impo.modeling.features import preprocessing_stages

SCHEMA = "hs2 string, transport_mode string, log_fob double"


def _features(spark, categorical, train_rows, score_rows):
    stages = preprocessing_stages(categorical, ["log_fob"])
    model = Pipeline(stages=stages).fit(spark.createDataFrame(train_rows, SCHEMA))
    return model.transform(spark.createDataFrame(score_rows, SCHEMA)).collect()


def test_preprocessing_keeps_unseen_categories(spark) -> None:
    """Fit on hs2 values {"01"}, transform hs2 "99": no error, features vector produced."""
    rows = _features(spark, ["hs2"], [("01", "1", 1.0)], [("99", "1", 2.0), (None, "1", 3.0)])
    assert all(row.features is not None for row in rows)


def test_features_vector_is_onehot_plus_numeric(spark) -> None:
    train = [("01", "1", 1.0), ("02", "1", 1.0), ("03", "4", 1.0)]
    row = _features(spark, ["hs2", "transport_mode"], train, [("01", "4", 5.0)])[0]
    # hs2: 3 seen + 1 unseen bucket, minus the dropped last level = 3; mode: 2 + 1 - 1 = 2; numeric: 1
    assert row.features.size == 3 + 2 + 1
    assert row.features[-1] == pytest.approx(5.0)


def test_empty_categorical_gives_numeric_only_features(spark) -> None:
    row = _features(spark, [], [("01", "1", 1.0)], [("99", "1", 2.5)])[0]
    assert row.features.toArray().tolist() == [2.5]


@pytest.mark.parametrize(
    ("categorical", "numeric"),
    [([], []), (["hs2", "hs2"], ["log_fob"]), (["hs2"], ["hs2"])],
)
def test_preprocessing_rejects_empty_or_duplicate_columns(categorical, numeric) -> None:
    with pytest.raises(ValueError):
        preprocessing_stages(categorical, numeric)
