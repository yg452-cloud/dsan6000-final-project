"""Spark ML preprocessing: StringIndexer -> OneHotEncoder -> VectorAssembler.

Owner: C | Proposal step: 5
Fit only on training data; unseen categories at scoring time go to the "keep" bucket.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.ml.base import Estimator, Transformer


def preprocessing_stages(categorical: Sequence[str], numeric: Sequence[str]) -> list[Estimator | Transformer]:
    """Stages producing a `features` vector from the given columns.

    StringIndexer(handleInvalid="keep") per categorical column, one OneHotEncoder over the
    indexed columns, then VectorAssembler over the encoded and numeric columns.
    An empty `categorical` gives the scale-baseline preprocessing.
    """
    raise NotImplementedError("C: preprocessing_stages")
