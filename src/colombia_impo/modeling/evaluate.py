"""Out-of-time evaluation: overall, monthly and group errors for both models.

Owner: C | Proposal step: 6
Reads: saved models, validation and holdout years
Writes: PREDICTIONS on S3; results/modeling/errors_<group>.csv
Run: python -m colombia_impo.modeling.evaluate --split validation|holdout
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame


def predict(model: PipelineModel, df: DataFrame, model_name: str) -> DataFrame:
    """Return df with prediction (log scale), residual = label - prediction, and model = model_name."""
    raise NotImplementedError("C: predict")


def error_metrics(predictions: DataFrame, group_cols: Sequence[str] = ()) -> DataFrame:
    """Columns: model, *group_cols, records, log_mae, log_rmse."""
    raise NotImplementedError("C: error_metrics")


def main() -> int:
    """Score the chosen split with both models, write predictions and error tables; return exit code.

    Group tables: overall, fech_month, transport_mode, hs2, size decile of fob_usd, sparse channel.
    """
    raise NotImplementedError("C: evaluate.main")


if __name__ == "__main__":
    raise SystemExit(main())
