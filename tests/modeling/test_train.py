"""Tests for modeling.train (owner C)."""

import pytest
from pyspark.ml import PipelineModel

from colombia_impo.modeling.train import MODEL_NAMES, build_pipeline, train_models

SCHEMA = "hs2 string, log_fob double, log_weight double, label double"
REGRESSION = {"max_iter": 100, "reg_param": 0.0, "elastic_net_param": 0.0}
PARAMS = {
    "numeric_features": ["log_fob", "log_weight"],
    "categorical_features": ["hs2"],
    "regression": REGRESSION,
}


def _train_rows(spark):
    # label = 1 + 2 * log_fob + 0.5 * log_weight, plus 3 for hs2 "02"
    rows = []
    for fob in range(1, 6):
        for weight in range(1, 4):
            for hs2, shift in (("01", 0.0), ("02", 3.0)):
                rows.append((hs2, float(fob), float(weight), 1 + 2 * fob + 0.5 * weight + shift))
    return spark.createDataFrame(rows, SCHEMA)


def test_build_pipeline_recovers_linear_coefficients(spark) -> None:
    model = build_pipeline([], ["log_fob", "log_weight"], REGRESSION).fit(
        _train_rows(spark).where("hs2 = '01'")
    )
    regression = model.stages[-1]
    assert regression.coefficients.toArray().tolist() == pytest.approx([2.0, 0.5], abs=1e-6)
    assert regression.intercept == pytest.approx(1.0, abs=1e-6)


def test_build_pipeline_rejects_missing_regression_params() -> None:
    with pytest.raises(ValueError):
        build_pipeline([], ["log_fob"], {"max_iter": 100})


def test_train_models_fits_baseline_and_logistics(spark) -> None:
    models = train_models(_train_rows(spark), PARAMS)
    assert tuple(models) == MODEL_NAMES
    assert all(isinstance(model, PipelineModel) for model in models.values())
    assert models["baseline"].stages[-1].numFeatures == 2
    assert models["logistics"].stages[-1].numFeatures > 2


def test_logistics_model_fits_better_when_category_matters(spark) -> None:
    train = _train_rows(spark)
    models = train_models(train, PARAMS)
    rmse = {name: model.stages[-1].summary.rootMeanSquaredError for name, model in models.items()}
    assert rmse["logistics"] < rmse["baseline"]
    assert rmse["logistics"] == pytest.approx(0.0, abs=1e-6)


def test_train_models_rejects_empty_training_data(spark) -> None:
    with pytest.raises(ValueError):
        train_models(spark.createDataFrame([], SCHEMA), PARAMS)


def test_saved_model_loads_back(spark, tmp_path) -> None:
    model = train_models(_train_rows(spark), PARAMS)["logistics"]
    path = str(tmp_path / "logistics")
    model.write().overwrite().save(path)
    assert PipelineModel.load(path).stages[-1].numFeatures == model.stages[-1].numFeatures


def test_configured_regression_gives_unseen_category_a_middle_prediction(spark) -> None:
    """With the configured reg_param, an unseen hs2 lands between the seen hs2 predictions."""
    from colombia_impo.common.params import load_params

    regression = load_params("modeling")["regression"]
    assert regression["reg_param"] > 0  # zero leaves one-hot columns collinear with the intercept
    models = train_models(_train_rows(spark), {**PARAMS, "regression": regression})
    score = spark.createDataFrame([(hs2, 3.0, 2.0, 0.0) for hs2 in ("01", "02", "99")], SCHEMA)
    preds = {r.hs2: r.prediction for r in models["logistics"].transform(score).collect()}
    assert preds["01"] < preds["99"] < preds["02"]
