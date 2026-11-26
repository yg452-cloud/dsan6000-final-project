"""Time the same aggregation on raw CSV and on the cleaned Parquet.

Owner: A | Proposal: engineering comparison (Week 4 Parquet)
Reads: raw CSVs for a few months, IMPORTS for the same months
Writes: results/pipeline/storage_benchmark.csv
Run: python -m colombia_impo.pipeline.storage_benchmark --months 2024-01 2024-02 2024-03
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class BenchmarkResult:
    storage: str          # "csv" or "parquet"
    months: int
    seconds: float
    rows: int


def csv_source(spark: SparkSession, months: list[str]) -> DataFrame:
    """Cleaned-column DataFrame read straight from the raw CSVs (reuse ingest_spark.read_group)."""
    raise NotImplementedError("A: csv_source")


def parquet_source(spark: SparkSession, imports_uri: str, months: list[str]) -> DataFrame:
    """The same months read from IMPORTS with partition filters."""
    raise NotImplementedError("A: parquet_source")


def time_query(source: DataFrame, storage: str, months: int) -> BenchmarkResult:
    """Run annual freight burden (sum freight / sum FOB by year) and time it end to end."""
    raise NotImplementedError("A: time_query")


def main() -> int:
    """Run both sources, write the CSV; return exit code."""
    raise NotImplementedError("A: storage_benchmark.main")


if __name__ == "__main__":
    raise SystemExit(main())
