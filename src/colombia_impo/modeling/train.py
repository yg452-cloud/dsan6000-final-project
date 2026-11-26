"""Train the scale baseline and the logistics model, then save both pipelines.

Owner: C | Proposal step: 5
Reads: IMPORTS, configs/modeling.yaml
Writes: MODEL_BASELINE and MODEL_LOGISTICS on S3 (full PipelineModels, preprocessing included)
Run: python -m colombia_impo.modeling.train [--master spark://<ip>:7077]
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from pyspark.ml import Pipeline, PipelineModel
from pyspark.sql import DataFrame

MODEL_NAMES = ("baseline", "logistics")


def build_pipeline(categorical: Sequence[str], numeric: Sequence[str],
                   regression: Mapping[str, Any]) -> Pipeline:
    """preprocessing_stages + LinearRegression(labelCol="label") with the given regression params."""
    raise NotImplementedError("C: build_pipeline")


def train_models(train: DataFrame, params: Mapping[str, Any]) -> dict[str, PipelineModel]:
    """Fit "baseline" (numeric features only) and "logistics" (numeric + categorical)."""
    raise NotImplementedError("C: train_models")


def main() -> int:
    """Load data and params, train both models, save them with overwrite; return exit code."""
    raise NotImplementedError("C: train.main")


if __name__ == "__main__":
    raise SystemExit(main())
