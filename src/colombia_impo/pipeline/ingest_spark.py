"""PySpark version of steps 2-3: clean the monthly import CSVs on S3 into partitioned Parquet.

  * input files come from results/pipeline/impo_manifest.csv (run python -m colombia_impo.pipeline.build_manifest first);
  * files are grouped by delimiter and header, read one file per call, then unioned;
  * every field is read as text, rows with the wrong number of fields are dropped,
    invalid UTF-8 bytes become U+FFFD, and numbers follow the shared parsing rule;
  * parsed records get the three quality flags defined in common.tables;
  * output is <output>/year=YYYY/month=MM/*.parquet, overwriting only those partitions;
    a month whose new source has no records gets an empty partition rather than old rows or none.

After writing, the job counts rows and FOB per month from the written Parquet and
saves them to results/pipeline/ingest_spark_log.csv as a quality record.

Usage:
  python -m colombia_impo.pipeline.ingest_spark                                  # local[*]
  python -m colombia_impo.pipeline.ingest_spark --master spark://<private-ip>:7077
  python -m colombia_impo.pipeline.ingest_spark --months 2024-01 2024-02         # subset
  add --event-log-dir file:///tmp/spark-events to keep the event log as run evidence
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from functools import reduce

import boto3
import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from colombia_impo.common.config import PROJECT_ROOT, Settings, load_settings, split_s3_uri
from colombia_impo.common.params import load_params
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, table_uri
from colombia_impo.pipeline.build_manifest import MANIFEST_CSV

SENTINEL_LIMIT = 1e300  # 1.79769e+308 is used as a missing-value placeholder
TEXT_FIELDS = ["FECH", "PAISGEN", "PAISPRO", "VIATRANS", "NABAN", "CODLUIN", "LUIN", "CUIDAEXP"]
NUMERIC_FIELDS = ["PNK", "VAFODO", "FLETE"]
REQUIRED_FIELDS = TEXT_FIELDS + NUMERIC_FIELDS

LOG_DIR = PROJECT_ROOT / "results" / "pipeline"
SPARK_LOG = LOG_DIR / "ingest_spark_log.csv"
HEADER_BYTES = 65536
PATH_PARTITION_PATTERN = r"Impo_(\d{4})/(\d{2})_"
PARTITION_DIR_PATTERN = r"/year=(\d{4})/month=(\d{1,2})/"


def normalise_header(name: str) -> str:
    """Strip BOM bytes, quotes and spaces so every layout shares one header."""
    return re.sub(r"[^A-Z0-9]", "", name.upper())


@dataclass(frozen=True)
class SourceLayout:
    delimiter: str
    columns: tuple[str, ...]  # normalised header names, in file order


def read_manifest(months: list[str] | None) -> list[dict]:
    if not MANIFEST_CSV.exists():
        raise FileNotFoundError(f"{MANIFEST_CSV} not found; run python -m colombia_impo.pipeline.build_manifest first")
    with MANIFEST_CSV.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        raise ValueError(f"{MANIFEST_CSV} has no monthly CSVs")
    if not months:
        return rows
    wanted = set(months)
    selected = [r for r in rows if f"{int(r['year'])}-{int(r['month']):02d}" in wanted]
    if len(selected) != len(wanted):
        raise ValueError(f"Some --months are not in the manifest: {sorted(wanted)}")
    return selected


def parse_layout(first_line: str) -> SourceLayout:
    """Delimiter and normalised column names from a raw header line."""
    delimiter = ";" if first_line.count(";") > first_line.count(",") else ","
    columns = tuple(normalise_header(name) for name in first_line.rstrip("\r\n").split(delimiter))
    duplicates = {c for c in columns if columns.count(c) > 1}
    if duplicates:
        raise ValueError(f"Duplicate header names after normalising: {sorted(duplicates)}")
    missing = [f for f in REQUIRED_FIELDS if f not in columns]
    if missing:
        raise ValueError(f"Missing columns {missing}")
    return SourceLayout(delimiter, columns)


def detect_layout(s3_uri: str, region: str | None) -> SourceLayout:
    bucket, key = split_s3_uri(s3_uri)
    head = boto3.client("s3", region_name=region).get_object(
        Bucket=bucket, Key=key, Range=f"bytes=0-{HEADER_BYTES - 1}"
    )["Body"].read()
    try:
        return parse_layout(head.split(b"\n", 1)[0].decode("latin-1"))
    except ValueError as error:
        raise ValueError(f"{s3_uri}: {error}") from error


def group_by_layout(rows: list[dict], region: str | None) -> dict[SourceLayout, list[str]]:
    groups: dict[SourceLayout, list[str]] = defaultdict(list)
    for row in rows:
        groups[detect_layout(row["s3_uri"], region)].append(row["s3_uri"])
    return dict(groups)


def clean_num(column: Column) -> Column:
    """Numeric text -> double; decimal-comma aware; placeholders and junk -> null."""
    text = F.trim(column)
    decimal_comma = F.regexp_replace(F.regexp_replace(text, r"\.", ""), ",", ".")
    parsed = (
        F.when(column.isNull() | text.isin("", "-"), F.lit(None))
        .when(F.instr(text, ",") > 0, decimal_comma.cast("double"))
        .otherwise(text.cast("double"))
    )
    return F.when(F.isnan(parsed) | (F.abs(parsed) > SENTINEL_LIMIT), F.lit(None)).otherwise(parsed)


def hs2_from_naban(column: Column) -> Column:
    """First two digits of the 10-digit tariff code; null when the code is empty.

    Most months store NABAN as plain digits with leading zeros dropped (406904000).
    2023-07 stores it as a formatted number (8.409.993.000,00), so the decimal part
    and separators are removed before padding back to 10 digits.
    """
    digits = F.regexp_replace(F.regexp_replace(F.trim(column), r",\d*$", ""), r"\D", "")
    return F.when(digits != "", F.substring(F.lpad(digits, 10, "0"), 1, 2))


def core_columns(df: DataFrame) -> DataFrame:
    """Select and clean the core fields used by the analysis."""
    fech = F.trim(F.col("FECH"))
    source = F.regexp_replace(F.input_file_name(), "^s3a://", "s3://")
    malformed = [F.col("_corrupt_record").isNotNull().alias("malformed_csv")] if "_corrupt_record" in df.columns else []
    return df.select(
        (F.lit(2000) + F.substring(fech, 1, 2).cast("int")).alias("fech_year"),
        F.substring(fech, 3, 2).cast("int").alias("fech_month"),
        F.lpad(F.trim(F.col("PAISGEN")), 3, "0").alias("origin_country"),
        F.lpad(F.trim(F.col("PAISPRO")), 3, "0").alias("dispatch_country"),
        F.trim(F.col("VIATRANS")).alias("transport_mode"),
        F.upper(F.trim(F.col("CODLUIN"))).alias("entry_code"),
        F.upper(F.trim(F.col("LUIN"))).alias("entry_name"),
        F.upper(F.trim(F.col("CUIDAEXP"))).alias("exporter_city"),
        hs2_from_naban(F.col("NABAN")).alias("hs2"),
        clean_num(F.col("PNK")).alias("net_weight_kg"),
        clean_num(F.col("VAFODO")).alias("fob_usd"),
        clean_num(F.col("FLETE")).alias("freight_usd"),
        source.alias("source_file"),
        *malformed,
    ).withColumn("year", F.regexp_extract("source_file", PATH_PARTITION_PATTERN, 1).cast("int")
    ).withColumn("month", F.regexp_extract("source_file", PATH_PARTITION_PATTERN, 2))


def add_quality_flags(df: DataFrame, placeholder_freight_max_usd: float) -> DataFrame:
    """Flag invalid measurements and dates without removing any parsed record."""
    positive_values = (F.col("net_weight_kg") > 0) & (F.col("fob_usd") > 0) & (F.col("freight_usd") > 0)
    return df.withColumns({
        "flag_nonpositive_value": ~F.coalesce(positive_values, F.lit(False)),
        "flag_invalid_month": ~F.coalesce(F.col("fech_month").between(1, 12), F.lit(False)),
        "flag_placeholder_freight": F.coalesce(F.col("freight_usd") <= placeholder_freight_max_usd, F.lit(False)),
    })


def read_group(spark: SparkSession, layout: SourceLayout, uris: list[str], *, mode: str = "DROPMALFORMED") -> DataFrame:
    """Read files that share a layout.

    Each file is its own spark.read call, then the frames are unioned. Passing many
    s3a paths to one read makes Spark check them from parallel threads, which fails
    with "TemporaryAWSCredentialsProvider has no credentials" under Hadoop 3.3.4
    session credentials. The scan and write are still distributed across executors.
    """
    schema = StructType([StructField(name, StringType()) for name in layout.columns])
    if mode == "PERMISSIVE":
        schema = schema.add("_corrupt_record", StringType())
    reader = (
        spark.read.schema(schema)
        .option("header", True)
        .option("sep", layout.delimiter)
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", mode)
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("encoding", "UTF-8")
    )
    frames = [reader.csv(to_s3a(uri)) for uri in uris]
    return core_columns(reduce(DataFrame.unionByName, frames))


def read_layouts(
    spark: SparkSession, groups: dict[SourceLayout, list[str]], *, mode: str = "DROPMALFORMED"
) -> DataFrame:
    return reduce(
        DataFrame.unionByName,
        (read_group(spark, layout, uris, mode=mode) for layout, uris in groups.items()),
    )


def partition_filter(months: list[str]) -> Column:
    """Match YYYY-MM strings against the curated partition keys."""
    year_month = F.concat_ws("-", F.col("year").cast("string"), F.lpad(F.col("month").cast("string"), 2, "0"))
    return year_month.isin(months)


def requested_partitions(groups: dict[SourceLayout, list[str]], output_uri: str) -> list[str]:
    """Output partitions of the source months being ingested, e.g. <output>/year=2024/month=02."""
    months = {match.groups() for uris in groups.values() for uri in uris
              if (match := re.search(PATH_PARTITION_PATTERN, uri))}
    return [f"{output_uri.rstrip('/')}/year={int(year)}/month={month}" for year, month in sorted(months)]


def partition_files(spark: SparkSession, uri: str) -> frozenset[str]:
    """Names of the files in one partition directory; empty when it does not exist."""
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(to_s3a(uri))
    storage = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not storage.exists(path):
        return frozenset()
    return frozenset(status.getPath().getName() for status in storage.listStatus(path))


def write_curated(spark: SparkSession, groups: dict[SourceLayout, list[str]], output_uri: str) -> None:
    """Replace the partition of every source month in `groups` and keep all other months.

    Dynamic partition overwrite replaces only partitions that receive rows, so a month whose
    new source has no records would keep its old files, or never get a partition on its first
    ingest. Such a month gets a single empty Parquet file instead, so it is still a scanned month.
    """
    threshold = float(load_params("pipeline")["placeholder_freight_max_usd"])
    combined = add_quality_flags(read_layouts(spark, groups), threshold)
    before = {uri: partition_files(spark, uri) for uri in requested_partitions(groups, output_uri)}
    (combined.repartition("year", "month")
     .write.mode("overwrite").option("compression", "zstd")
     .partitionBy("year", "month").parquet(to_s3a(output_uri)))
    empty = spark.createDataFrame([], combined.drop("year", "month").schema)
    for uri, files in before.items():
        if partition_files(spark, uri) == files:
            empty.write.mode("overwrite").option("compression", "zstd").parquet(to_s3a(uri))


def written_months(curated: DataFrame) -> set[tuple[int, int]]:
    """(year, month) of every partition holding a Parquet file, including months with zero rows.

    A month with no records is written as an empty file, which groupBy cannot see. Telling
    "processed but empty" from "never processed" therefore needs the partition paths.
    """
    found = (re.search(PARTITION_DIR_PATTERN, path) for path in curated.inputFiles())
    return {(int(match[1]), int(match[2])) for match in found if match}


def monthly_summary(spark: SparkSession, output_uri: str, rows: list[dict]) -> pd.DataFrame:
    """Rows and FOB per manifest month; a written month without records reports zero rows."""
    wanted = sorted({(int(r["year"]), int(r["month"])) for r in rows})
    curated = spark.read.parquet(to_s3a(output_uri))
    missing = sorted(set(wanted) - written_months(curated))
    if missing:
        raise RuntimeError(f"No output partition for months {missing}")
    counts = (
        curated.groupBy("year", "month")
        .agg(F.count(F.lit(1)).alias("rows_loaded"), F.sum("fob_usd").alias("fob_usd_sum"))
        .toPandas()
        .astype({"year": int, "month": int})
    )
    return (
        pd.DataFrame(wanted, columns=["year", "month"])
        .merge(counts, how="left", on=["year", "month"], validate="one_to_one")
        .fillna({"rows_loaded": 0, "fob_usd_sum": 0.0})
        .astype({"rows_loaded": "int64"})
    )


def run(settings: Settings, args: argparse.Namespace, output_uri: str) -> int:
    rows = read_manifest(args.months)
    groups = group_by_layout(rows, settings.aws_region)
    print(f"{len(rows)} files in {len(groups)} layouts -> {output_uri}", flush=True)
    spark = build_spark("colombia-impo-ingest", args.master, settings.aws_region, args.event_log_dir, args.driver_memory)
    try:
        started = time.time()
        write_curated(spark, groups, output_uri)
        print(f"Write finished in {time.time() - started:.0f}s", flush=True)
        summary = monthly_summary(spark, output_uri, rows)
    finally:
        spark.stop()
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    summary.to_csv(SPARK_LOG, index=False)
    print(f"Months: {len(summary)}; rows: {summary.rows_loaded.sum():,}; log -> {SPARK_LOG.relative_to(PROJECT_ROOT)}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="PySpark ingest of import CSVs to partitioned Parquet")
    parser.add_argument("--master", default="local[*]", help="local[*] or spark://<private-ip>:7077")
    parser.add_argument("--output", help="output prefix (default: <CURATED_URI>imports_spark/)")
    parser.add_argument("--months", nargs="*", help="only these months, as YYYY-MM")
    parser.add_argument("--driver-memory", default="6g", help="driver heap; in local mode it runs all tasks")
    parser.add_argument("--event-log-dir", help="keep the Spark event log here, e.g. file:///tmp/spark-events")
    args = parser.parse_args()
    try:
        settings = load_settings()
        output_uri = args.output or table_uri(settings, IMPORTS)
        return run(settings, args, output_uri)
    except (FileNotFoundError, ValueError, RuntimeError) as error:
        print(f"Spark ingest failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
