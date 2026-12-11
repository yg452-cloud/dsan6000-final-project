"""Small report tables from the review list: example records and the monthly listing share.

Owner: C | Proposal step: 7
Reads: REVIEW_LIST and IMPORTS for one source year
Writes: results/review/review_examples_<year>.csv, results/review/review_rate_<year>.csv
Run: python -m colombia_impo.review.examples --year 2024
Read-only: it never rewrites REVIEW_LIST. The example table carries no file path.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from colombia_impo.common.config import PROJECT_ROOT, load_settings
from colombia_impo.common.sample import eligible
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, QUALITY_FLAG_COLUMNS, REVIEW_LIST, table_uri

OUTPUT_DIR = PROJECT_ROOT / "results" / "review"
DEFAULT_PER_LEVEL = 3
NEAR_ZERO_USD = 1.0  # predicted freight below one dollar
EXAMPLE_COLUMNS = (
    "year", "month", "hs2", "origin_country", "transport_mode", "level", "group_records",
    "freight_usd", "predicted_freight_usd", "residual", "threshold", "excess",
    *QUALITY_FLAG_COLUMNS,
)


def pick_examples(listed: DataFrame, per_level: int = DEFAULT_PER_LEVEL) -> DataFrame:
    """Top per_level records of each fallback level by excess = residual - threshold."""
    if per_level < 1:
        raise ValueError(f"per_level must be at least 1, got {per_level}")
    ranked = Window.partitionBy("level").orderBy(F.col("excess").desc(), "year", "month")
    return (listed.withColumn("excess", F.col("residual") - F.col("threshold"))
            .withColumn("_rank", F.row_number().over(ranked))
            .where(F.col("_rank") <= per_level)
            .orderBy("level", F.col("excess").desc())
            .select(*EXAMPLE_COLUMNS))


def listing_rate(listed: DataFrame, scored: DataFrame) -> DataFrame:
    """Per source month: listed, listed_near_zero, scored and listed_share.

    scored has year, month, scored. listed_near_zero counts listed records whose predicted
    freight is below NEAR_ZERO_USD, where the log-scale model extrapolates for tiny declarations.
    """
    near_zero = (F.col("predicted_freight_usd") < NEAR_ZERO_USD).cast("long")
    counts = listed.groupBy("year", "month").agg(
        F.count(F.lit(1)).alias("listed"), F.sum(near_zero).alias("listed_near_zero"),
    )
    return (scored.join(counts, on=["year", "month"], how="left")
            .fillna(0, subset=["listed", "listed_near_zero"])
            .withColumn("listed", F.col("listed").cast("long"))
            .withColumn("listed_near_zero", F.col("listed_near_zero").cast("long"))
            .withColumn("listed_share", F.col("listed") / F.col("scored"))
            .orderBy("year", "month")
            .select("year", "month", "listed", "listed_near_zero", "scored", "listed_share"))


def scored_counts(imports: DataFrame) -> DataFrame:
    """Records that scoring sees per source month: the eligible sample."""
    return eligible(imports).groupBy("year", "month").agg(F.count(F.lit(1)).alias("scored"))


def write_csv(df: DataFrame, name: str) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / name
    df.toPandas().to_csv(path, index=False)
    print(f"{name} -> {path.relative_to(PROJECT_ROOT)}", flush=True)


def main() -> int:
    """Write the example and listing-share CSVs for --year; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--year", type=int, required=True, help="source year of the review list")
    parser.add_argument("--per-level", type=int, default=DEFAULT_PER_LEVEL)
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    args = parser.parse_args()

    settings = load_settings()
    spark = build_spark("colombia-impo-review-examples", args.master, settings.aws_region,
                        None, args.driver_memory)
    try:
        in_year = F.col("year") == args.year
        listed = spark.read.parquet(to_s3a(table_uri(settings, REVIEW_LIST))).where(in_year).cache()
        imports = spark.read.parquet(to_s3a(table_uri(settings, IMPORTS))).where(in_year)
        write_csv(pick_examples(listed, args.per_level), f"review_examples_{args.year}.csv")
        write_csv(listing_rate(listed, scored_counts(imports)), f"review_rate_{args.year}.csv")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
