"""Score records with the frozen model and thresholds; output the review list.

Owner: C | Proposal step: 7
Reads: MODEL_LOGISTICS, REVIEW_THRESHOLDS, IMPORTS for the months to score
Writes: REVIEW_LIST on S3, partitioned by year/month; results/review/review_summary_<label>.csv
Run: python -m colombia_impo.review.score --months 2024-11   (or --year 2024)
Output is a list of records to review, not a fraud label.
Months are the source partitions (year=/month=) of IMPORTS, the same months ingest --months rewrites.
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Iterable, Sequence
from functools import reduce

import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from colombia_impo.common.config import PROJECT_ROOT, Settings, load_settings
from colombia_impo.common.params import load_params
from colombia_impo.common.sample import eligible
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import (
    IMPORTS, MODEL_LOGISTICS, REVIEW_COLUMNS, REVIEW_LIST, REVIEW_THRESHOLDS, table_uri,
)
from colombia_impo.modeling.dataset import add_model_columns
from colombia_impo.modeling.evaluate import predict
from colombia_impo.pipeline.ingest_spark import written_months
from colombia_impo.review.calibrate import REVIEW_MODEL, level_name

OUTPUT_DIR = PROJECT_ROOT / "results" / "review"
MONTH_PATTERN = re.compile(r"^(\d{4})-(\d{2})$")


def assign_thresholds(predictions: DataFrame, thresholds: DataFrame,
                      fallback: Sequence[Sequence[str]]) -> DataFrame:
    """Attach the first fallback level whose group exists: adds level, group_records, threshold.

    Also adds rule_version. Rows with no group at any level keep nulls and are never listed.
    """
    scored = predictions
    for i, group_cols in enumerate(fallback):
        name = level_name(group_cols)
        level = thresholds.where(F.col("level") == name).select(
            *group_cols, F.lit(name).alias(f"_level_{i}"), F.col("records").alias(f"_records_{i}"),
            F.col("threshold").alias(f"_threshold_{i}"), F.col("rule_version").alias(f"_rule_{i}"),
        )
        scored = scored.join(F.broadcast(level), on=list(group_cols), how="left")

    def first(prefix: str) -> F.Column:
        return F.coalesce(*[F.col(f"{prefix}_{i}") for i in range(len(fallback))])

    temporary = [f"{prefix}_{i}" for prefix in ("_level", "_records", "_threshold", "_rule")
                 for i in range(len(fallback))]
    return scored.select(
        *predictions.columns, first("_level").alias("level"), first("_records").alias("group_records"),
        first("_threshold").alias("threshold"), first("_rule").alias("rule_version"),
    ).drop(*temporary)


def review_list(scored: DataFrame) -> DataFrame:
    """Keep residual > threshold. Columns: source_file, year, month, freight_usd, predicted_freight_usd,
    residual, threshold, level, group_records, quality flags, rule_version.

    hs2, origin_country and transport_mode are kept too, so the app can show the comparable group.
    """
    listed = scored.where(F.col("threshold").isNotNull() & (F.col("residual") > F.col("threshold")))
    return listed.withColumn("predicted_freight_usd", F.expm1("prediction")).select(*REVIEW_COLUMNS)


def parse_months(values: Sequence[str]) -> list[tuple[int, int]]:
    """["2024-11", ...] -> sorted [(2024, 11), ...]; rejects bad formats and months."""
    if not values:
        raise ValueError("give at least one month as YYYY-MM")
    months = set()
    for value in values:
        match = MONTH_PATTERN.match(value)
        if not match or not 1 <= int(match.group(2)) <= 12:
            raise ValueError(f"month must look like 2024-11, got {value!r}")
        months.add((int(match.group(1)), int(match.group(2))))
    return sorted(months)


def score_months(spark: SparkSession, settings: Settings, months: Sequence[tuple[int, int]]) -> int:
    """Score the given source months, overwrite their REVIEW_LIST partitions; return rows listed.

    Reads only the frozen logistics model and thresholds; never retrains. Entry point for D.
    Every month needs an IMPORTS partition: an empty REVIEW_LIST partition means "scored,
    nothing listed", so a month that was never ingested must fail rather than get one.
    """
    params = load_params("review")
    wanted = reduce(lambda acc, ym: acc | ((F.col("year") == ym[0]) & (F.col("month") == ym[1])),
                    months, F.lit(False))
    curated = spark.read.parquet(to_s3a(table_uri(settings, IMPORTS)))
    missing = sorted(set(months) - written_months(curated))
    if missing:
        raise ValueError(f"No {IMPORTS} partition for months {missing}; ingest them before scoring")
    imports = curated.where(wanted)
    model = PipelineModel.load(to_s3a(table_uri(settings, MODEL_LOGISTICS)))
    thresholds = spark.read.parquet(to_s3a(table_uri(settings, REVIEW_THRESHOLDS)))
    versions = {row.rule_version for row in thresholds.select("rule_version").distinct().collect()}
    if versions != {params["rule_version"]}:
        raise ValueError(f"thresholds have rule_version {versions}, configs/review.yaml says "
                         f"{params['rule_version']!r}; rerun review.calibrate")
    predictions = predict(model, add_model_columns(eligible(imports)), REVIEW_MODEL)
    listed = review_list(assign_thresholds(predictions, thresholds, params["group_fallback"])).cache()
    try:
        # Materialize scoring across executors before writing each small monthly file.
        listed_count = listed.count()
        # Dynamic overwrite skips empty partitions, leaving stale listings on a retry.
        root = to_s3a(table_uri(settings, REVIEW_LIST))
        for year, month in sorted(set(months)):
            partition = listed.where((F.col("year") == year) & (F.col("month") == month))
            (partition.drop("year", "month").coalesce(1).write.mode("overwrite").option("compression", "zstd")
             .parquet(f"{root}year={year}/month={month}"))
        write_summary(listed, months)
        return listed_count
    finally:
        listed.unpersist()


def write_summary(listed: DataFrame, months: Sequence[tuple[int, int]]) -> None:
    """Small CSV of listed records per month and fallback level, for the report."""
    first, last = months[0], months[-1]
    label = f"{first[0]}-{first[1]:02d}" if first == last else f"{first[0]}-{first[1]:02d}_{last[0]}-{last[1]:02d}"
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / f"review_summary_{label}.csv"
    summary = listed.groupBy("year", "month", "level").agg(
        F.count(F.lit(1)).alias("listed"), F.sum("freight_usd").alias("freight_usd"),
    ).orderBy("year", "month", "level")
    add_unlisted_months(summary.toPandas(), months).to_csv(path, index=False)
    print(f"summary -> {path.relative_to(PROJECT_ROOT)}", flush=True)


def add_unlisted_months(summary: pd.DataFrame, months: Iterable[tuple[int, int]]) -> pd.DataFrame:
    """Add a zero row, with an empty level, for each scored month that listed no declaration.

    A month scored without listings then stays distinct from a month never scored, which has no row.
    """
    present = {(int(year), int(month)) for year, month in zip(summary.year, summary.month)}
    missing = sorted(set(months) - present)
    if not missing:
        return summary
    zeros = pd.DataFrame({"year": [year for year, _ in missing], "month": [month for _, month in missing],
                          "level": None, "listed": 0, "freight_usd": 0.0})
    frames = [frame for frame in (summary, zeros) if not frame.empty]
    return pd.concat(frames, ignore_index=True).sort_values(
        ["year", "month", "level"], na_position="first", ignore_index=True)


def main() -> int:
    """Score --months, write REVIEW_LIST partitions; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--months", nargs="+", help="source months as YYYY-MM")
    which.add_argument("--year", type=int, help="score every month of this source year")
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--event-log-dir", help="retain Spark execution evidence")
    args = parser.parse_args()

    months = parse_months(args.months) if args.months else [(args.year, m) for m in range(1, 13)]
    settings = load_settings()
    spark = build_spark("colombia-impo-score", args.master, settings.aws_region,
                        args.event_log_dir, args.driver_memory)
    try:
        listed = score_months(spark, settings, months)
        print(f"{REVIEW_LIST}: {listed} records listed for {len(months)} month(s)", flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
