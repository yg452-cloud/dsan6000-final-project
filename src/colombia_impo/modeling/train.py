"""Train the scale baseline and the logistics model, then save both pipelines.

Owner: C | Proposal step: 5
Reads: IMPORTS, configs/modeling.yaml
Writes: MODEL_BASELINE and MODEL_LOGISTICS on S3 (full PipelineModels, preprocessing included)
Run: python -m colombia_impo.modeling.train [--master spark://<ip>:7077]
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from typing import Any

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame

from colombia_impo.common.config import load_settings
from colombia_impo.common.params import load_params
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, MODEL_BASELINE, MODEL_LOGISTICS, table_uri
from colombia_impo.modeling.dataset import add_model_columns, split_by_year
from colombia_impo.modeling.features import FEATURES_COL, preprocessing_stages

MODEL_NAMES = ("baseline", "logistics")
MODEL_TABLES = {"baseline": MODEL_BASELINE, "logistics": MODEL_LOGISTICS}
LABEL_COL = "label"
# configs/modeling.yaml `regression` key -> LinearRegression parameter
REGRESSION_PARAMS = {"max_iter": "maxIter", "reg_param": "regParam", "elastic_net_param": "elasticNetParam"}


def build_pipeline(categorical: Sequence[str], numeric: Sequence[str],
                   regression: Mapping[str, Any]) -> Pipeline:
    """preprocessing_stages + LinearRegression(labelCol="label") with the given regression params."""
    missing = [key for key in REGRESSION_PARAMS if key not in regression]
    if missing:
        raise ValueError(f"regression params missing {missing}")
    regressor = LinearRegression(
        featuresCol=FEATURES_COL, labelCol=LABEL_COL,
        **{spark_name: regression[key] for key, spark_name in REGRESSION_PARAMS.items()},
    )
    return Pipeline(stages=[*preprocessing_stages(categorical, numeric), regressor])


def train_models(train: DataFrame, params: Mapping[str, Any]) -> dict[str, PipelineModel]:
    """Fit "baseline" (numeric features only) and "logistics" (numeric + categorical)."""
    numeric = list(params["numeric_features"])
    categorical = list(params["categorical_features"])
    feature_sets = {"baseline": [], "logistics": categorical}
    if train.isEmpty():
        raise ValueError("training data is empty; check train_years and the eligible sample")
    return {
        name: build_pipeline(feature_sets[name], numeric, params["regression"]).fit(train)
        for name in MODEL_NAMES
    }


def main() -> int:
    """Load data and params, train both models, save them with overwrite; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--event-log-dir", help="retain Spark execution evidence")
    parser.add_argument("--input", help="A's imports_spark Parquet URI; outputs still use CURATED_URI")
    args = parser.parse_args()

    settings = load_settings()
    params = load_params("modeling")
    spark = build_spark("colombia-impo-train", args.master, settings.aws_region,
                        args.event_log_dir, args.driver_memory)
    train = None
    try:
        imports = spark.read.parquet(to_s3a(args.input or table_uri(settings, IMPORTS)))
        columns = ["fech_year", LABEL_COL, *params["numeric_features"], *params["categorical_features"]]
        split = split_by_year(add_model_columns(imports), params)
        # Both models scan the same training rows several times.
        train = split.train.select(*columns).persist(StorageLevel.MEMORY_AND_DISK)
        for name, model in train_models(train, params).items():
            uri = table_uri(settings, MODEL_TABLES[name])
            model.write().overwrite().save(to_s3a(uri))
            print(f"{name} -> {uri}", flush=True)
    finally:
        if train is not None:
            train.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
