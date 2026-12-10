"""Update one source month using A's ingest, B's benchmarks and C's frozen scoring rules."""

from __future__ import annotations

import argparse
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from colombia_impo.benchmark.build_benchmarks import build_all
from colombia_impo.common import tables
from colombia_impo.common.config import FIRST_YEAR, LAST_YEAR, Settings, load_settings, split_s3_uri
from colombia_impo.common.params import load_params
from colombia_impo.common.sample import eligible
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.incremental.registry import RegistryEntry, append_entry, is_processed, latest_entry, read_registry
from colombia_impo.pipeline import build_manifest, ingest_spark


def find_new_months(manifest: pd.DataFrame, registry: pd.DataFrame) -> list[tuple[int, int]]:
    """Return unprocessed source months in chronological order."""
    return sorted({(int(row.year), int(row.month)) for row in manifest.itertuples()
                   if not is_processed(registry, int(row.year), int(row.month), row.s3_uri, row.etag)})


def source_version(settings: Settings, year: int, month: int) -> tuple[str, str]:
    """Use A's manifest selection rules on the current S3 listing for this month."""
    if not (FIRST_YEAR <= year <= LAST_YEAR and 1 <= month <= 12):
        raise ValueError(f"Month outside the study period: {year}-{month:02d}")
    prefix = f"{settings.raw_uri}Impo_{year}/{month:02d}_"
    objects = [obj for obj in build_manifest.list_objects(replace(settings, raw_uri=prefix))
               if build_manifest.parse_key(obj["Key"]) == (year, month)]
    if len(objects) != 1:
        raise ValueError(f"Expected one monthly CSV under {prefix}, found {len(objects)}")
    bucket, _ = split_s3_uri(settings.raw_uri)
    row = build_manifest.build_manifest_frame(objects, bucket).iloc[0]
    return row.s3_uri, row.etag


def clean_month(spark: SparkSession, settings: Settings, year: int, month: int,
                *, source_uri: str | None = None) -> int:
    """Apply A's parser and flags. Replace exactly one partition, even for zero rows."""
    if source_uri is None:
        source_uri, _ = source_version(settings, year, month)
    layout = ingest_spark.detect_layout(source_uri, settings.aws_region)
    parsed = ingest_spark.read_group(spark, layout, [source_uri])
    cutoff = float(load_params("pipeline")["placeholder_freight_max_usd"])
    clean = ingest_spark.add_quality_flags(parsed, cutoff)
    root = to_s3a(tables.table_uri(settings, tables.IMPORTS))
    target = f"{root}year={year}/month={month:02d}"
    clean.drop("year", "month").write.mode("overwrite").option("compression", "zstd").parquet(target)
    return spark.read.parquet(target).count()


def refresh_benchmarks(spark: SparkSession, settings: Settings) -> None:
    """Refresh all four B tables from the complete, updated imports history."""
    imports = spark.read.parquet(to_s3a(tables.table_uri(settings, tables.IMPORTS)))
    base_year = int(load_params("benchmark")["base_year"])
    if eligible(imports).where(F.col("fech_year") == base_year).isEmpty():
        raise ValueError(f"No eligible imports for benchmark base year {base_year}")
    for name, frame in build_all(imports).items():
        writer = frame.coalesce(1).write.mode("overwrite").option("compression", "zstd")
        if name == tables.BENCHMARK_GROUPS:
            writer = writer.option("partitionOverwriteMode", "static").partitionBy("level")
        writer.parquet(to_s3a(tables.table_uri(settings, name)))


def score_month(spark: SparkSession, settings: Settings, year: int, month: int) -> int:
    """Apply C's existing model and thresholds to eligible rows in the selected source partition."""
    from colombia_impo.review.score import score_months

    return score_months(spark, settings, [(year, month)])


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def begin_month(settings: Settings, year: int, month: int, force: bool = False) -> RegistryEntry:
    uri, etag = source_version(settings, year, month)
    registry = read_registry(settings)
    if not force and is_processed(registry, year, month, uri, etag):
        return replace(RegistryEntry(**latest_entry(registry, year, month).to_dict()), message="skipped")
    entry = RegistryEntry(uri, etag, year, month, "started", _now(), "", 0, 0,
                          str(load_params("review")["rule_version"]))
    append_entry(settings, entry)
    return entry


def run_stage(stage: str, spark: SparkSession, settings: Settings, entry: RegistryEntry) -> RegistryEntry:
    if stage == "clean_month":
        count = clean_month(spark, settings, entry.year, entry.month, source_uri=entry.source_uri)
        return replace(entry, input_rows=count)
    if stage == "refresh_benchmarks":
        refresh_benchmarks(spark, settings)
        return entry
    if stage == "score_month":
        if load_params("review")["rule_version"] != entry.rule_version:
            raise ValueError("Review configuration changed during this update")
        count = score_month(spark, settings, entry.year, entry.month)
        return replace(entry, output_rows=count)
    raise ValueError(f"Unknown update stage {stage!r}")


def finish_month(settings: Settings, entry: RegistryEntry) -> RegistryEntry:
    if source_version(settings, entry.year, entry.month) != (entry.source_uri, entry.etag):
        raise ValueError("Source file changed during this update; rerun the month")
    result = replace(entry, status="success", finished_at=_now())
    append_entry(settings, result)
    return result


def record_failure(settings: Settings, entry: RegistryEntry, error: Exception) -> None:
    append_entry(settings, replace(entry, status="failed", finished_at=_now(),
                                   message=f"{type(error).__name__}: {error}"))


STAGES = ("clean_month", "refresh_benchmarks", "score_month")


def process_month(spark: SparkSession | None, settings: Settings, year: int, month: int,
                  force: bool = False, *, master: str = "local[*]") -> RegistryEntry:
    """Check the registry before starting Spark. Return the prior success on a skip."""
    entry = begin_month(settings, year, month, force)
    if entry.status == "success":
        return entry
    try:
        session = nullcontext(spark) if spark is not None else build_spark(
            "colombia-impo-monthly-update", master, settings.aws_region)
        with session as active:
            for stage in STAGES:
                entry = run_stage(stage, active, settings, entry)
        return finish_month(settings, entry)
    except Exception as error:
        record_failure(settings, entry, error)
        raise


def parse_month(value: str) -> tuple[int, int]:
    try:
        parsed = datetime.strptime(value, "%Y-%m")
        if parsed.strftime("%Y-%m") == value and FIRST_YEAR <= parsed.year <= LAST_YEAR:
            return parsed.year, parsed.month
    except ValueError:
        pass
    raise ValueError(f"Expected YYYY-MM in {FIRST_YEAR}–{LAST_YEAR}, got {value!r}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True, metavar="YYYY-MM")
    parser.add_argument("--force", action="store_true", help="reprocess a previously successful file")
    parser.add_argument("--master", default="local[*]")
    args = parser.parse_args()
    try:
        year, month = parse_month(args.month)
    except ValueError as error:
        parser.error(str(error))
    entry = process_month(None, load_settings(), year, month, args.force, master=args.master)
    print(f"{args.month} {entry.message or entry.status} | cleaned={entry.input_rows} "
          f"listed={entry.output_rows} rule={entry.rule_version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
