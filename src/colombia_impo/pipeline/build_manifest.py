"""Step 1: list the raw import CSVs on S3 and fix one file per study month.

Keeps Impo_<year>/<NN_Month>/<Month>.csv for 2012-2024, ignoring .dta/.sav/.txt
copies and .ipynb_checkpoints. Fails if any study month has zero or several CSVs.

Usage: .venv/bin/python -m colombia_impo.pipeline.build_manifest
Output: results/pipeline/impo_manifest.csv (path, size, last modified, ETag per month)
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import boto3
import pandas as pd
from botocore.exceptions import BotoCoreError, ClientError

from colombia_impo.common.config import FIRST_YEAR, LAST_YEAR, PROJECT_ROOT, Settings, load_settings, split_s3_uri

MANIFEST_DIR = PROJECT_ROOT / "results" / "pipeline"
MANIFEST_CSV = MANIFEST_DIR / "impo_manifest.csv"
MONTHS_PER_YEAR = 12

# <prefix>Impo_2024/01_Enero/Enero.csv
KEY_PATTERN = re.compile(r"Impo_(?P<year>\d{4})/(?P<month>\d{2})_[^/]+/[^/]+\.csv$")


def parse_key(key: str) -> tuple[int, int] | None:
    """Return (year, month) for a study-period monthly CSV key, else None."""
    if ".ipynb_checkpoints" in key:
        return None
    match = KEY_PATTERN.search(key)
    if not match:
        return None
    year, month = int(match["year"]), int(match["month"])
    if not (FIRST_YEAR <= year <= LAST_YEAR and 1 <= month <= MONTHS_PER_YEAR):
        return None
    return year, month


def list_objects(settings: Settings) -> list[dict]:
    bucket, prefix = split_s3_uri(settings.raw_uri)
    client = boto3.client("s3", region_name=settings.aws_region)
    paginator = client.get_paginator("list_objects_v2")
    return [obj for page in paginator.paginate(Bucket=bucket, Prefix=prefix) for obj in page.get("Contents", [])]


def build_manifest_frame(objects: list[dict], bucket: str) -> pd.DataFrame:
    rows = []
    for obj in objects:
        parsed = parse_key(obj["Key"])
        if parsed is None:
            continue
        rows.append({
            "year": parsed[0],
            "month": parsed[1],
            "s3_uri": f"s3://{bucket}/{obj['Key']}",
            "size_bytes": obj["Size"],
            "last_modified": obj["LastModified"].isoformat(),
            "etag": obj["ETag"].strip('"'),
        })
    return pd.DataFrame(rows).sort_values(["year", "month"]).reset_index(drop=True)


def check_coverage(manifest: pd.DataFrame) -> None:
    """Every study month must have exactly one CSV."""
    expected = pd.MultiIndex.from_product(
        [range(FIRST_YEAR, LAST_YEAR + 1), range(1, MONTHS_PER_YEAR + 1)], names=["year", "month"]
    )
    counts = manifest.groupby(["year", "month"]).size().reindex(expected, fill_value=0)
    problems = counts[counts != 1]
    if not problems.empty:
        raise ValueError(f"Months without exactly one CSV:\n{problems.to_string()}")


def main() -> int:
    try:
        settings = load_settings()
        bucket, _ = split_s3_uri(settings.raw_uri)
        manifest = build_manifest_frame(list_objects(settings), bucket)
        check_coverage(manifest)
    except (ValueError, BotoCoreError, ClientError) as error:
        print(f"Manifest failed: {error}", file=sys.stderr)
        return 1
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    manifest.to_csv(MANIFEST_CSV, index=False)
    total_gb = manifest.size_bytes.sum() / 1e9
    print(f"{len(manifest)} monthly CSVs, {total_gb:.1f} GB -> {MANIFEST_CSV.relative_to(PROJECT_ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
