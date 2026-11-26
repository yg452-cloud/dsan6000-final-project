"""Entry script: build every benchmark table from the cleaned imports.

Owner: B | Proposal step: 4
Reads: IMPORTS, configs/benchmark.yaml
Writes: BENCHMARK_MONTHLY, BENCHMARK_ANNUAL, BENCHMARK_GROUPS, BENCHMARK_FIXED_BASKET on S3,
        and small CSV copies in results/benchmark/
Run: python -m colombia_impo.benchmark.build_benchmarks [--master spark://<ip>:7077]
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def build_all(imports: DataFrame) -> dict[str, DataFrame]:
    """Apply common.sample.eligible, then return {table name from common.tables: DataFrame}."""
    raise NotImplementedError("B: build_all")


def main() -> int:
    """Start Spark, read IMPORTS, build_all, write each table to S3 and results/benchmark/."""
    raise NotImplementedError("B: build_benchmarks.main")


if __name__ == "__main__":
    raise SystemExit(main())
