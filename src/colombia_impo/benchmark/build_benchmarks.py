"""Build B's benchmark tables from curated imports, with small local CSV copies.

Owner: B | RQ1. Run python -m colombia_impo.benchmark.build_benchmarks
with --master spark://<private-ip>:7077 to use an existing Spark cluster.
"""

from __future__ import annotations

import argparse

from pyspark import StorageLevel
from pyspark.sql import DataFrame

from colombia_impo.benchmark.fixed_basket import base_weights, fixed_basket_burden
from colombia_impo.benchmark.group_compare import all_group_tables
from colombia_impo.benchmark.trends import annual_trend, monthly_trend
from colombia_impo.common.config import PROJECT_ROOT, load_settings
from colombia_impo.common.params import load_params
from colombia_impo.common.sample import eligible
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import (
    BENCHMARK_ANNUAL, BENCHMARK_FIXED_BASKET, BENCHMARK_GROUPS,
    BENCHMARK_MONTHLY, IMPORTS, table_uri,
)


def build_all(imports: DataFrame) -> dict[str, DataFrame]:
    """Apply the shared sample filter and return lazy tables for D's updater.

    This function neither writes tables nor starts/stops the caller's Spark
    session. Its caller controls persistence and output locations.
    """
    params = load_params("benchmark")
    sample = eligible(imports)
    keys = list(params["fixed_basket_keys"])
    weights = base_weights(sample, int(params["base_year"]), keys)
    return {
        BENCHMARK_MONTHLY: monthly_trend(sample),
        BENCHMARK_ANNUAL: annual_trend(sample),
        BENCHMARK_GROUPS: all_group_tables(sample, params["group_levels"], int(params["min_group_records"])),
        BENCHMARK_FIXED_BASKET: fixed_basket_burden(sample, weights, keys),
    }


def main() -> int:
    """Read curated imports once, write four S3 tables and local CSVs."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--event-log-dir", help="retain Spark execution evidence")
    parser.add_argument("--input", help="A's imports_spark Parquet URI; outputs still use CURATED_URI")
    args = parser.parse_args()

    settings = load_settings()
    spark = build_spark("colombia-impo-benchmarks", args.master, settings.aws_region,
                        args.event_log_dir, args.driver_memory)
    imports = None
    try:
        # Cache only B's columns; repeated aggregations can spill to local disk.
        input_uri = args.input or table_uri(settings, IMPORTS)
        imports = spark.read.parquet(to_s3a(input_uri)).select(
            "fech_year", "fech_month", "hs2", "origin_country", "transport_mode",
            "entry_code", "net_weight_kg", "fob_usd", "freight_usd",
        ).persist(StorageLevel.MEMORY_AND_DISK)
        params = load_params("benchmark")
        if base_weights(eligible(imports), int(params["base_year"]),
                        params["fixed_basket_keys"]).isEmpty():
            raise ValueError("No eligible FOB in the configured base year; no benchmark tables were written")
        tables = build_all(imports)
        output_dir = PROJECT_ROOT / "results" / "benchmark"
        output_dir.mkdir(parents=True, exist_ok=True)
        for name, table in tables.items():
            result = table.persist(StorageLevel.MEMORY_AND_DISK)
            try:
                # These published aggregates contain only hundreds of rows.
                # Avoid hundreds of tiny S3 objects and serial commit operations.
                writer = result.coalesce(1).write.mode("overwrite").option("compression", "zstd")
                if name == BENCHMARK_GROUPS:
                    # Refresh all levels, including removal of obsolete levels.
                    writer = writer.option("partitionOverwriteMode", "static").partitionBy("level")
                writer.parquet(to_s3a(table_uri(settings, name)))
                local = output_dir / f"{name.rsplit('/', 1)[-1]}.csv"
                result.toPandas().to_csv(local, index=False)
                print(f"{name} -> {local.relative_to(PROJECT_ROOT)}", flush=True)
            finally:
                result.unpersist()
    finally:
        if imports is not None:
            imports.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
