"""Record counts of the train / validation / holdout split, for the report.

Owner: C | Proposal step: 5
Reads: IMPORTS (all source partitions; the split is by declaration year fech_year)
Writes: results/modeling/split_records.csv
Run: python -m colombia_impo.modeling.split_summary
Uses split_by_year, so the counts match exactly what training and evaluation see.
"""

from __future__ import annotations

import argparse
import csv
from collections.abc import Mapping
from typing import Any

from pyspark.sql import DataFrame

from colombia_impo.common.config import PROJECT_ROOT, load_settings
from colombia_impo.common.params import load_params
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, table_uri
from colombia_impo.modeling.dataset import split_by_year

OUTPUT_PATH = PROJECT_ROOT / "results" / "modeling" / "split_records.csv"
SPLITS = (("train", "train_years"), ("validation", "validation_years"), ("holdout", "holdout_years"))


def split_records(imports: DataFrame, params: Mapping[str, Any]) -> list[dict[str, Any]]:
    """One row per split: split name, its years joined by spaces, eligible record count."""
    split = split_by_year(imports, params)
    return [
        {"split": name, "years": " ".join(str(year) for year in params[key]),
         "records": getattr(split, name).count()}
        for name, key in SPLITS
    ]


def main() -> int:
    """Count the split records and write split_records.csv; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    args = parser.parse_args()

    settings = load_settings()
    spark = build_spark("colombia-impo-split-summary", args.master, settings.aws_region,
                        None, args.driver_memory)
    try:
        imports = spark.read.parquet(to_s3a(table_uri(settings, IMPORTS)))
        rows = split_records(imports, load_params("modeling"))
    finally:
        spark.stop()
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT_PATH.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=("split", "years", "records"))
        writer.writeheader()
        writer.writerows(rows)
    print(f"split records -> {OUTPUT_PATH.relative_to(PROJECT_ROOT)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
