"""Single definition of the eligible analysis sample, shared by benchmark and modeling.

Owner: A. Change it only with B and C, since it moves every metric and model.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from colombia_impo.common.config import FIRST_YEAR, LAST_YEAR


def eligible(df: DataFrame, first_year: int = FIRST_YEAR, last_year: int = LAST_YEAR) -> DataFrame:
    """Rows with a valid declaration month in the study years and positive weight, FOB and freight.

    Uses the declaration date (fech_year, fech_month), not the source folder partition.
    """
    return df.where(
        F.col("fech_year").between(first_year, last_year)
        & F.col("fech_month").between(1, 12)
        & (F.col("net_weight_kg") > 0)
        & (F.col("fob_usd") > 0)
        & (F.col("freight_usd") > 0)
    )
