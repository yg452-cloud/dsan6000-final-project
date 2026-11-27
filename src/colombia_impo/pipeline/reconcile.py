"""Check that raw CSVs and the cleaned Parquet agree month by month.

Owner: A | Proposal step: 3 (acceptance: rows, months and FOB totals match)
Reads: results/pipeline/impo_manifest.csv, raw CSVs on RAW_URI, IMPORTS
Writes: results/pipeline/reconciliation.csv
Run: python -m colombia_impo.pipeline.reconcile
"""

from __future__ import annotations

import argparse

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from colombia_impo.common.config import load_settings
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, PARTITION_COLUMNS, table_uri
from colombia_impo.pipeline.ingest_spark import LOG_DIR, group_by_layout, partition_filter, read_layouts, read_manifest

FOB_RELATIVE_TOLERANCE = 1e-9


def month_totals(df: DataFrame, prefix: str) -> pd.DataFrame:
    return (
        df.groupBy(*PARTITION_COLUMNS)
        .agg(
            F.count("*").alias(f"{prefix}_rows"),
            F.coalesce(F.sum("fob_usd"), F.lit(0.0)).alias(f"{prefix}_fob_usd"),
        )
        .toPandas()
        .astype({"year": int, "month": int})
    )


def raw_month_totals(spark: SparkSession, manifest: pd.DataFrame) -> pd.DataFrame:
    """Per manifest month: raw data rows (header excluded) and FOB total parsed with the same rule
    as ingest_spark.clean_num. Columns: year, month, raw_rows, raw_fob_usd.
    """
    region = spark.sparkContext.getConf().get("spark.hadoop.fs.s3a.endpoint.region")
    groups = group_by_layout(manifest.to_dict("records"), region)
    # Retain malformed raw records so dropped rows appear in reconciliation.
    raw = read_layouts(spark, groups, mode="PERMISSIVE")
    totals = month_totals(raw, "raw")
    expected = manifest[list(PARTITION_COLUMNS)].astype(int)
    return (
        expected.merge(totals, how="left", on=list(PARTITION_COLUMNS), validate="one_to_one")
        .fillna({"raw_rows": 0, "raw_fob_usd": 0.0})
        .astype({"raw_rows": "int64"})
    )


def parquet_month_totals(spark: SparkSession, imports_uri: str, months: list[str] | None = None) -> pd.DataFrame:
    """Per partition of the cleaned Parquet. Columns: year, month, parquet_rows, parquet_fob_usd."""
    curated = spark.read.parquet(to_s3a(imports_uri))
    if months:
        curated = curated.where(partition_filter(months))
    return month_totals(curated, "parquet")


def compare_totals(raw: pd.DataFrame, parquet: pd.DataFrame,
                   fob_tolerance: float = FOB_RELATIVE_TOLERANCE) -> pd.DataFrame:
    """Join on (year, month) and return all months with columns rows_diff, fob_rel_diff, is_match.

    A month missing on either side is a mismatch. Rows dropped as malformed must be explained in
    the report, not hidden.
    """
    joined = raw.merge(parquet, on=list(PARTITION_COLUMNS), how="outer", validate="one_to_one", indicator=True)
    joined["rows_diff"] = joined["parquet_rows"] - joined["raw_rows"]
    fob_difference = (joined["parquet_fob_usd"] - joined["raw_fob_usd"]).abs()
    relative_difference = fob_difference / joined["raw_fob_usd"].abs()
    joined["fob_rel_diff"] = relative_difference.mask(fob_difference.eq(0), 0.0)
    joined["is_match"] = (
        joined["_merge"].eq("both") & joined["rows_diff"].eq(0) & joined["fob_rel_diff"].le(fob_tolerance)
    )
    return joined.drop(columns="_merge").sort_values(list(PARTITION_COLUMNS), ignore_index=True)


def main() -> int:
    """Write results/pipeline/reconciliation.csv; return 0 if every month matches, else 2."""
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
    mismatches = result.loc[~result["is_match"]]
    print(f"{len(result) - len(mismatches)} of {len(result)} months reconciled -> {output}")
    if not mismatches.empty:
        print(mismatches.to_string(index=False))
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
