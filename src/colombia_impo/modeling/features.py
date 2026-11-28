"""Spark ML preprocessing: StringIndexer -> OneHotEncoder -> VectorAssembler.

Owner: C | Proposal step: 5
Fit only on training data; unseen categories at scoring time go to the "keep" bucket.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.ml.base import Estimator, Transformer
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler

FEATURES_COL = "features"


def preprocessing_stages(categorical: Sequence[str], numeric: Sequence[str]) -> list[Estimator | Transformer]:
    """Stages producing a `features` vector from the given columns.

    StringIndexer(handleInvalid="keep") per categorical column, one OneHotEncoder over the
    indexed columns, then VectorAssembler over the encoded and numeric columns.
    An empty `categorical` gives the scale-baseline preprocessing.
    """
    _check_columns(categorical, numeric)
    stages: list[Estimator | Transformer] = []
    encoded: list[str] = []
    if categorical:
        indexed = [f"{col}_idx" for col in categorical]
        encoded = [f"{col}_vec" for col in categorical]
        stages.append(StringIndexer(inputCols=list(categorical), outputCols=indexed, handleInvalid="keep"))
        stages.append(OneHotEncoder(inputCols=indexed, outputCols=encoded))
    stages.append(VectorAssembler(inputCols=[*encoded, *numeric], outputCol=FEATURES_COL))
    return stages


def _check_columns(categorical: Sequence[str], numeric: Sequence[str]) -> None:
    """Fail fast on an empty feature list or a column named twice."""
    columns = [*categorical, *numeric]
    if not columns:
        raise ValueError("preprocessing needs at least one feature column")
    duplicates = sorted({col for col in columns if columns.count(col) > 1})
    if duplicates:
        raise ValueError(f"feature columns listed more than once: {duplicates}")
