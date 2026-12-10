"""Account for the monthly raw CSV totals in the cleaned Parquet and rejected rows.

Owner: A | Proposal step: 3 (acceptance: rows, months and FOB totals match)
Reads: results/pipeline/impo_manifest.csv, raw CSVs on RAW_URI, IMPORTS
Writes: results/pipeline/reconciliation.csv
Run: python -m colombia_impo.pipeline.reconcile
"""

from __future__ import annotations

import argparse

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from colombia_impo.common.config import load_settings
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, PARTITION_COLUMNS, table_uri
from colombia_impo.pipeline.ingest_spark import (
    LOG_DIR, group_by_layout, partition_filter, read_layouts, read_manifest, written_months,
)

FOB_RELATIVE_TOLERANCE = 1e-9


def month_totals(df: DataFrame, prefix: str, *extra_aggregates: Column) -> pd.DataFrame:
    return (
        df.groupBy(*PARTITION_COLUMNS)
        .agg(
            F.count("*").alias(f"{prefix}_rows"),
            F.coalesce(F.sum("fob_usd"), F.lit(0.0)).alias(f"{prefix}_fob_usd"),
            *extra_aggregates,
        )
        .toPandas()
        .astype({"year": int, "month": int})
    )


def raw_month_totals(spark: SparkSession, manifest: pd.DataFrame) -> pd.DataFrame:
    """Compute raw and malformed totals, plus the FOB total of well-formed rows."""
    region = spark.sparkContext.getConf().get("spark.hadoop.fs.s3a.endpoint.region")
    groups = group_by_layout(manifest.to_dict("records"), region)
    # Retain malformed raw records so dropped rows appear in reconciliation.
    raw = read_layouts(spark, groups, mode="PERMISSIVE")
    malformed = F.col("malformed_csv")
    totals = month_totals(
        raw,
        "raw",
        F.count(F.when(malformed, 1)).alias("malformed_rows"),
        F.coalesce(F.sum(F.when(malformed, F.col("fob_usd"))), F.lit(0.0)).alias("malformed_fob_usd"),
        F.coalesce(F.sum(F.when(~malformed, F.col("fob_usd"))), F.lit(0.0)).alias("accepted_fob_usd"),
    )
    expected = manifest[list(PARTITION_COLUMNS)].astype(int)
    return (
        expected.merge(totals, how="left", on=list(PARTITION_COLUMNS), validate="one_to_one")
        .fillna({
            "raw_rows": 0, "raw_fob_usd": 0.0, "malformed_rows": 0,
            "malformed_fob_usd": 0.0, "accepted_fob_usd": 0.0,
        })
        .astype({"raw_rows": "int64", "malformed_rows": "int64"})
    )


def parquet_month_totals(spark: SparkSession, imports_uri: str, months: list[str] | None = None) -> pd.DataFrame:
    """Per partition of the cleaned Parquet. Columns: year, month, parquet_rows, parquet_fob_usd.

    A partition written without records (its source CSV had only a header) reports zero rows,
    so it reconciles against an empty raw month. A month with no partition stays absent and
    therefore does not reconcile.
    """
    curated = spark.read.parquet(to_s3a(imports_uri))
    written = written_months(curated)
    if months:
        curated = curated.where(partition_filter(months))
        written = {(year, month) for year, month in written if f"{year}-{month:02d}" in months}
    totals = month_totals(curated, "parquet")
    counted = set(zip(totals["year"], totals["month"]))
    empty = pd.DataFrame(
        [(year, month, 0, 0.0) for year, month in sorted(written - counted)],
        columns=list(totals.columns),
    )
    return (pd.concat([totals, empty], ignore_index=True) if not empty.empty else totals).astype(
        {"year": int, "month": int, "parquet_rows": "int64"}
    )


def relative_fob_difference(actual: pd.Series, expected: pd.Series) -> pd.Series:
    difference = (actual - expected).abs()
    return (difference / expected.abs()).mask(difference.eq(0), 0.0)


def compare_totals(raw: pd.DataFrame, parquet: pd.DataFrame,
                   fob_tolerance: float = FOB_RELATIVE_TOLERANCE) -> pd.DataFrame:
    """Report the original raw differences and reconcile the well-formed rows separately."""
    malformed_fob = raw.get("malformed_fob_usd", 0.0)
    raw = raw.assign(
        malformed_rows=raw.get("malformed_rows", 0),
        malformed_fob_usd=malformed_fob,
        accepted_fob_usd=raw.get("accepted_fob_usd", raw["raw_fob_usd"] - malformed_fob),
    )
    joined = raw.merge(parquet, on=list(PARTITION_COLUMNS), how="outer", validate="one_to_one", indicator=True)
    both_months = joined["_merge"].eq("both")
    joined["rows_diff"] = joined["parquet_rows"] - joined["raw_rows"]
    joined["fob_rel_diff"] = relative_fob_difference(joined["parquet_fob_usd"], joined["raw_fob_usd"])
    joined["is_match"] = (
        both_months & joined["rows_diff"].eq(0) & joined["fob_rel_diff"].le(fob_tolerance)
    )
    joined["accepted_rows_diff"] = joined["rows_diff"] + joined["malformed_rows"]
    joined["accepted_fob_rel_diff"] = relative_fob_difference(joined["parquet_fob_usd"], joined["accepted_fob_usd"])
    joined["is_reconciled"] = (
        both_months & joined["accepted_rows_diff"].eq(0) & joined["accepted_fob_rel_diff"].le(fob_tolerance)
    )
    return joined.drop(columns="_merge").sort_values(list(PARTITION_COLUMNS), ignore_index=True)


def main() -> int:
    """Write the audit CSV. Return 2 if any month has an unexplained difference."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--months", nargs="+", help="only these YYYY-MM source months")
    args = parser.parse_args()

    settings = load_settings()
    manifest = pd.DataFrame(read_manifest(args.months))
    spark = build_spark("colombia-impo-reconcile", args.master, settings.aws_region, driver_memory=args.driver_memory)
    try:
        raw = raw_month_totals(spark, manifest)
        curated = parquet_month_totals(spark, table_uri(settings, IMPORTS), args.months)
        result = compare_totals(raw, curated)
    finally:
        spark.stop()

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    output = LOG_DIR / "reconciliation.csv"
    result.to_csv(output, index=False)
    mismatches = result.loc[~result["is_reconciled"]]
    print(f"{len(result) - len(mismatches)} of {len(result)} months reconciled -> {output}")
    exclusions = result.loc[result["malformed_rows"].gt(0), ["year", "month", "malformed_rows", "malformed_fob_usd"]]
    if not exclusions.empty:
        print("Malformed CSV records excluded during ingest:")
        print(exclusions.to_string(index=False))
    if not mismatches.empty:
        print(mismatches.to_string(index=False))
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
