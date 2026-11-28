"""Time the same aggregation on raw CSV and on the cleaned Parquet.

Owner: A | Proposal: engineering comparison (Week 4 Parquet)
Reads: raw CSVs for a few months, IMPORTS for the same months
Writes: results/pipeline/storage_benchmark.csv
Run: python -m colombia_impo.pipeline.storage_benchmark --months 2024-01 2024-02 2024-03
"""

from __future__ import annotations

import argparse
import math
import time
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from colombia_impo.common.config import load_settings
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, table_uri
from colombia_impo.pipeline.ingest_spark import LOG_DIR, group_by_layout, partition_filter, read_layouts, read_manifest
from colombia_impo.pipeline.spark_evidence import job_group_bytes_read, read_event_log


@dataclass(frozen=True)
class BenchmarkResult:
    storage: str          # "csv" or "parquet"
    months: int
    seconds: float
    rows: int
    annual_burden: tuple[tuple[int, float | None], ...] = ()


def csv_source(spark: SparkSession, months: list[str]) -> DataFrame:
    """Cleaned-column DataFrame read straight from the raw CSVs (reuse ingest_spark.read_group)."""
    region = spark.sparkContext.getConf().get("spark.hadoop.fs.s3a.endpoint.region")
    groups = group_by_layout(read_manifest(months), region)
    return read_layouts(spark, groups)


def parquet_source(spark: SparkSession, imports_uri: str, months: list[str]) -> DataFrame:
    """The same months read from IMPORTS with partition filters."""
    return spark.read.parquet(to_s3a(imports_uri)).where(partition_filter(months))


def time_query(source: DataFrame, storage: str, months: int) -> BenchmarkResult:
    """Run annual freight burden (sum freight / sum FOB by year) and time it end to end."""
    started = time.perf_counter()
    totals = source.groupBy(F.col("year").cast("int").alias("year")).agg(
        F.sum("freight_usd").alias("freight_usd"),
        F.sum("fob_usd").alias("fob_usd"),
    )
    burden = totals.select(
        "year", F.when(F.col("fob_usd") != 0, F.col("freight_usd") / F.col("fob_usd")).alias("burden")
    ).collect()
    seconds = time.perf_counter() - started
    annual_burden = tuple(sorted((row.year, row.burden) for row in burden))
    return BenchmarkResult(storage, months, seconds, len(burden), annual_burden)


def check_annual_burden(csv_result: BenchmarkResult, parquet_result: BenchmarkResult) -> None:
    csv_values = dict(csv_result.annual_burden)
    parquet_values = dict(parquet_result.annual_burden)
    if not csv_values or csv_values.keys() != parquet_values.keys():
        raise ValueError("The CSV and Parquet queries returned different or empty sets of years")
    for year, csv_burden in csv_values.items():
        parquet_burden = parquet_values[year]
        if csv_burden is None or parquet_burden is None:
            matches = csv_burden is parquet_burden
        else:
            matches = math.isclose(csv_burden, parquet_burden, rel_tol=1e-9, abs_tol=1e-12)
        if not matches:
            raise ValueError(f"Annual freight burden differs for {year}: {csv_burden} vs {parquet_burden}")


def main() -> int:
    """Run both sources, write the CSV; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--months", nargs="+", required=True, help="YYYY-MM source months to compare")
    args = parser.parse_args()

    settings = load_settings()
    selected = list(dict.fromkeys(args.months))
    with TemporaryDirectory(prefix="colombia-impo-benchmark-") as directory:
        event_dir = Path(directory)
        spark = build_spark(
            "colombia-impo-storage-benchmark", args.master, settings.aws_region, event_dir.as_uri(), args.driver_memory
        )
        try:
            context = spark.sparkContext
            app_id = context.applicationId
            context.setJobGroup("csv", "CSV annual freight burden")
            csv_result = time_query(csv_source(spark, selected), "csv", len(selected))
            context.setJobGroup("parquet", "Parquet annual freight burden")
            parquet_result = time_query(parquet_source(spark, table_uri(settings, IMPORTS), selected), "parquet", len(selected))
        finally:
            spark.stop()
        events = read_event_log(event_dir / app_id)

    check_annual_burden(csv_result, parquet_result)
    result = pd.DataFrame([
        {
            "storage": benchmark.storage,
            "months": benchmark.months,
            "selected_months": " ".join(selected),
            "seconds": benchmark.seconds,
            "rows": benchmark.rows,
            "bytes_read": job_group_bytes_read(events, benchmark.storage),
        }
        for benchmark in (csv_result, parquet_result)
    ])
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    output = LOG_DIR / "storage_benchmark.csv"
    result.to_csv(output, index=False)
    print(result.to_string(index=False))
    print(f"Storage comparison -> {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
