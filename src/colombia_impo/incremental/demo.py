"""Run B/C stages and publish a validated dashboard release.

The full DAG trains C and stores its models and thresholds in CURATED_URI.
Result manifests distinguish freshly trained outputs from reused reference CSVs.
"""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
import json
import re
import subprocess
import sys

import boto3
import pandas as pd

from colombia_impo.common.config import PROJECT_ROOT, load_settings, split_s3_uri

BENCHMARK_FILES = ("trend_monthly.csv", "trend_annual.csv", "group_burden.csv", "fixed_basket.csv")
C_FILES = tuple(f"modeling/errors_{split}_{group}.csv"
                for split in ("validation", "holdout")
                for group in ("overall", "month", "transport_mode", "hs2", "size", "sparse_channel")) + (
    "review/review_summary_2024-01_2024-12.csv", "review/thresholds.csv")


def check_inputs() -> dict:
    settings = load_settings()
    bucket, prefix = split_s3_uri(settings.imports_uri)
    s3 = boto3.client("s3", region_name=settings.aws_region)
    months = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            match = re.fullmatch(re.escape(prefix) + r"year=(\d{4})/month=(\d{1,2})/[^/]+\.parquet", obj["Key"])
            if match:
                months.add(tuple(map(int, match.groups())))
    expected = {(year, month) for year in range(2012, 2025) for month in range(1, 13)}
    if months != expected:
        raise ValueError(f"Incomplete A output: missing {sorted(expected - months)}")
    return {"imports_uri": settings.imports_uri, "months": len(months)}


def run_benchmarks(master: str, driver_memory: str = "3g") -> dict:
    events = PROJECT_ROOT / "data" / "airflow" / "spark-events"
    events.mkdir(parents=True, exist_ok=True)
    subprocess.run([sys.executable, "-u", "-m", "colombia_impo.benchmark.build_benchmarks",
                    "--master", master, "--driver-memory", driver_memory,
                    "--event-log-dir", events.as_uri()], cwd=PROJECT_ROOT, check=True)
    counts = {name: len(pd.read_csv(PROJECT_ROOT / "results/benchmark" / name)) for name in BENCHMARK_FILES}
    if counts["trend_monthly.csv"] != 156 or counts["trend_annual.csv"] != 13:
        raise ValueError(f"Unexpected benchmark coverage: {counts}")
    return counts


def reference_results() -> dict:
    files = {}
    for name in C_FILES:
        path = PROJECT_ROOT / "results" / name
        frame = pd.read_csv(path)
        if frame.empty:
            raise ValueError(f"Empty C reference file: {name}")
        files[name] = {"rows": len(frame), "sha256": sha256(path.read_bytes()).hexdigest()}
    for split in ("validation", "holdout"):
        frame = pd.read_csv(PROJECT_ROOT / f"results/modeling/errors_{split}_overall.csv")
        if set(frame.model) != {"baseline", "logistics"} or frame[["log_mae", "log_rmse"]].isna().any().any():
            raise ValueError(f"Incomplete {split} model evaluation")
    return {"source": "repository_reference_results", "retrained": False,
            "individual_review_records_available": False, "files": files}


def run_c_stage(stage: str, master: str, driver_memory: str = "3g") -> dict:
    stages = {"train": ("modeling.train", []),
              "validation": ("modeling.evaluate", ["--split", "validation"]),
              "holdout": ("modeling.evaluate", ["--split", "holdout"]),
              "calibrate": ("review.calibrate", []),
              "score": ("review.score", ["--year", "2024"])}
    module, arguments = stages[stage]
    events = PROJECT_ROOT / "data/airflow/spark-events"
    events.mkdir(parents=True, exist_ok=True)
    subprocess.run([sys.executable, "-u", "-m", "colombia_impo." + module,
                    "--master", master, "--driver-memory", driver_memory,
                    "--event-log-dir", events.as_uri(), *arguments], cwd=PROJECT_ROOT, check=True)
    return {"stage": stage, "status": "complete"}


def trained_results() -> dict:
    result = reference_results()
    result.update(source="trained_in_current_bucket", retrained=True,
                  individual_review_records_available=True, curated_uri=load_settings().curated_uri)
    return result


def publish_results(benchmarks: dict, reference: dict) -> dict:
    settings = load_settings()
    bucket, prefix = split_s3_uri(settings.curated_uri)
    s3 = boto3.client("s3", region_name=settings.aws_region)
    release_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    release_prefix = prefix + "dashboard/releases/" + release_id + "/"
    paths = ["benchmark/" + name for name in BENCHMARK_FILES] + list(C_FILES)
    # Upload a complete immutable release before switching the reader pointer.
    for name in paths:
        s3.put_object(Bucket=bucket, Key=release_prefix + name,
                      Body=(PROJECT_ROOT / "results" / name).read_bytes(), ContentType="text/csv")
    manifest = {"release_id": release_id, "published_at": datetime.now(timezone.utc).isoformat(),
                "release_uri": f"s3://{bucket}/{release_prefix}",
                "imports_uri": settings.imports_uri, "benchmark_rows": benchmarks, "c_results": reference}
    body = (json.dumps(manifest, indent=2) + "\n").encode()
    s3.put_object(Bucket=bucket, Key=release_prefix + "manifest.json", Body=body, ContentType="application/json")
    return manifest


def verify_release(manifest: dict) -> dict:
    settings = load_settings()
    bucket, prefix = split_s3_uri(manifest["release_uri"])
    s3 = boto3.client("s3", region_name=settings.aws_region)
    def read(name):
        return pd.read_csv(BytesIO(s3.get_object(Bucket=bucket, Key=prefix + name)["Body"].read()))
    annual = read("benchmark/trend_annual.csv")
    monthly = read("benchmark/trend_monthly.csv")
    groups = read("benchmark/group_burden.csv")
    review = read("review/review_summary_2024-01_2024-12.csv")
    if len(annual) != 13 or len(monthly) != 156:
        raise ValueError("Published dashboard coverage is incomplete")
    # Every 2024 month must have been scored; a month that listed nothing has a zero row.
    unscored = sorted(set(range(1, 13)) - set(review.month.astype(int)))
    if unscored:
        raise ValueError(f"Published review summary is missing 2024 months {unscored}")
    if int(annual.records.sum()) != int(monthly.records.sum()):
        raise ValueError("Monthly and annual eligible record counts disagree")
    if set(groups.level) != {"hs2", "origin_country", "transport_mode", "entry_code"}:
        raise ValueError("Missing benchmark grouping levels")
    for name, meta in manifest["c_results"]["files"].items():
        payload = s3.get_object(Bucket=bucket, Key=prefix + name)["Body"].read()
        if sha256(payload).hexdigest() != meta["sha256"]:
            raise ValueError(f"C reference changed during publication: {name}")
    result = {"status": "validated", "release_id": manifest["release_id"],
              "eligible_records": int(annual.records.sum()), "annual_rows": len(annual),
              "monthly_rows": len(monthly), "group_rows": len(groups),
              "reference_review_rows": int(review.listed.sum()),
              "c_retrained": manifest["c_results"]["retrained"]}
    current_bucket, current_prefix = split_s3_uri(settings.curated_uri)
    body = (json.dumps(manifest, indent=2) + "\n").encode()
    s3.put_object(Bucket=current_bucket, Key=current_prefix + "dashboard/current.json",
                  Body=body, ContentType="application/json")
    target = PROJECT_ROOT / "results/incremental/dashboard_validation.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    (target.parent / "dashboard_release.json").write_bytes(body)
    target.write_text(json.dumps(result, indent=2) + "\n")
    return result


def publish_monthly_results() -> dict:
    """Refresh the dashboard from monthly-update outputs, keeping C models frozen."""
    import duckdb
    settings = load_settings()
    output = PROJECT_ROOT / "results"
    counts = {}
    with duckdb.connect() as db:
        db.execute("CREATE SECRET (TYPE s3, PROVIDER credential_chain, REGION ?)", [settings.aws_region])
        for name in BENCHMARK_FILES:
            table = name.removesuffix(".csv")
            glob = "level=*/*.parquet" if table == "group_burden" else "*.parquet"
            uri = settings.curated_uri + "benchmark/" + table + "/" + glob
            frame = db.execute("SELECT * FROM read_parquet(?, hive_partitioning=true)", [uri]).df()
            frame.to_csv(output / "benchmark" / name, index=False)
            counts[name] = len(frame)
        review = summarize_review_list(db, settings, 2024)
        review.to_csv(output / "review/review_summary_2024-01_2024-12.csv", index=False)
    reference = trained_results()
    reference.update(source="frozen_models_monthly_update", retrained=False)
    return verify_release(publish_results(counts, reference))


def summarize_review_list(db, settings, year: int) -> pd.DataFrame:
    """Listed records per month and level, with a zero row for each scored month that listed none.

    Scoring writes a partition file for every scored month, even an empty one, so a month
    without files was never scored. It stays absent, and verify_release rejects the release.
    """
    from colombia_impo.review.score import add_unlisted_months

    files = f"{settings.curated_uri}review_list/year={year}/month=*/*.parquet"
    listed = db.execute("""SELECT year, month, level, count(*) AS listed, sum(freight_usd) AS freight_usd
        FROM read_parquet(?, hive_partitioning=true)
        GROUP BY year, month, level ORDER BY year, month, level""", [files]).df()
    scored = {int(re.search(r"/month=(\d+)/", path).group(1))
              for (path,) in db.execute("SELECT file FROM glob(?)", [files]).fetchall()}
    return add_unlisted_months(listed, [(year, month) for month in scored])
