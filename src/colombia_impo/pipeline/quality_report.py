"""Per-month quality flag counts and a list of flagged records.

Owner: A | Proposal step: 2 (format and quality flags)
Reads: IMPORTS (needs the flag_* columns added to ingest_spark.py first)
Writes: results/pipeline/quality_by_month.csv, QUALITY_FLAGGED on S3
Run: python -m colombia_impo.pipeline.quality_report [--master spark://<ip>:7077]
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from colombia_impo.common.config import load_settings
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, PARTITION_COLUMNS, QUALITY_FLAG_COLUMNS, QUALITY_FLAGGED, table_uri
from colombia_impo.pipeline.ingest_spark import LOG_DIR


VALID_HS2_PATTERN = r"^(0[1-9]|[1-9][0-9])$"  # HS chapters 01-99


def flag_counts_by_month(df: DataFrame) -> DataFrame:
    """Return one row per (year, month): rows, one count per QUALITY_FLAG_COLUMNS entry, invalid_hs2.

    Example output columns: year, month, rows, flag_nonpositive_value, flag_invalid_month,
    flag_placeholder_freight, invalid_hs2. invalid_hs2 counts null or non-chapter codes and is
    a report-only check; it is not a column of IMPORTS.
    """
    counts = [F.count(F.when(F.col(flag), 1)).alias(flag) for flag in QUALITY_FLAG_COLUMNS]
    is_valid_hs2 = F.coalesce(F.col("hs2").rlike(VALID_HS2_PATTERN), F.lit(False))
    invalid_hs2 = F.count(F.when(~is_valid_hs2, 1)).alias("invalid_hs2")
    return df.groupBy(*PARTITION_COLUMNS).agg(
        F.count("*").alias("rows"), *counts, invalid_hs2
    ).orderBy(*PARTITION_COLUMNS)


def flagged_records(df: DataFrame, limit_per_flag: int | None = 1000) -> DataFrame:
    """Return one row per record and flag, optionally capped at `limit_per_flag` per flag.

    Keep source_file so each record can be traced back to its CSV.
    """
    reasons = F.array(*(F.when(F.col(flag), F.lit(flag)) for flag in QUALITY_FLAG_COLUMNS))
    flagged = df.withColumn("flag", F.explode(reasons)).where(F.col("flag").isNotNull())
    if limit_per_flag is None:
        return flagged

    per_flag = Window.partitionBy("flag").orderBy(*df.columns)
    return (
        flagged.withColumn("_rank", F.row_number().over(per_flag))
        .where(F.col("_rank") <= limit_per_flag)
        .drop("_rank")
    )


def main() -> int:
    """Read IMPORTS, write the monthly CSV locally and the flagged records to S3; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--limit-per-flag", type=int, help="sample at most this many records per flag")
    args = parser.parse_args()
    if args.limit_per_flag is not None and args.limit_per_flag < 0:
        parser.error("--limit-per-flag must be nonnegative")

    settings = load_settings()
    spark = build_spark("colombia-impo-quality", args.master, settings.aws_region, driver_memory=args.driver_memory)
    try:
        imports = spark.read.parquet(to_s3a(table_uri(settings, IMPORTS)))
        missing = set(QUALITY_FLAG_COLUMNS).difference(imports.columns)
        if missing:
            raise ValueError(f"Missing quality flags {sorted(missing)}. Run the full ingest before the quality report.")
        summary = flag_counts_by_month(imports).toPandas()
        target = to_s3a(table_uri(settings, QUALITY_FLAGGED))
        flagged_records(imports, args.limit_per_flag).write.mode("overwrite").option("compression", "zstd").parquet(target)
    finally:
        spark.stop()

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    output = LOG_DIR / "quality_by_month.csv"
    summary.to_csv(output, index=False)
    print(f"{len(summary)} months -> {output}; flagged records -> {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
