"""Out-of-time evaluation: overall, monthly and group errors for both models.

Owner: C | Proposal step: 6
Reads: saved models, validation and holdout years
Writes: PREDICTIONS on S3; results/modeling/errors_<split>_<group>.csv
Run: python -m colombia_impo.modeling.evaluate --split validation|holdout
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from functools import reduce
from typing import Any

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.feature import Bucketizer
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from colombia_impo.common.config import PROJECT_ROOT, load_settings
from colombia_impo.common.params import load_params
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.common.tables import IMPORTS, PREDICTIONS, QUALITY_FLAG_COLUMNS, table_uri
from colombia_impo.modeling.dataset import Split, add_model_columns, split_by_year
from colombia_impo.modeling.train import MODEL_NAMES, MODEL_TABLES

SPLITS = ("validation", "holdout")
QUANTILE_ERROR = 0.001
OUTPUT_DIR = PROJECT_ROOT / "results" / "modeling"
# Name of each error table -> grouping columns (overall has none)
ERROR_GROUPS: dict[str, tuple[str, ...]] = {
    "overall": (),
    "month": ("fech_month",),
    "transport_mode": ("transport_mode",),
    "hs2": ("hs2",),
    "size": ("size_bucket",),
    "sparse_channel": ("sparse_channel",),
}
PREDICTION_COLUMNS = (
    "source_file", "fech_year", "fech_month", "hs2", "origin_country", "dispatch_country",
    "transport_mode", "entry_code", "fob_usd", "net_weight_kg", "freight_usd",
    *QUALITY_FLAG_COLUMNS, "label", "prediction", "residual", "model",
)


def predict(model: PipelineModel, df: DataFrame, model_name: str) -> DataFrame:
    """Return df with prediction (log scale), residual = label - prediction, and model = model_name."""
    scored = model.transform(df)
    return scored.select(
        *df.columns, "prediction",
        (F.col("label") - F.col("prediction")).alias("residual"),
        F.lit(model_name).alias("model"),
    )


def error_metrics(predictions: DataFrame, group_cols: Sequence[str] = ()) -> DataFrame:
    """Columns: model, *group_cols, records, log_mae, log_rmse."""
    keys = ["model", *group_cols]
    return predictions.groupBy(*keys).agg(
        F.count(F.lit(1)).alias("records"),
        F.avg(F.abs("residual")).alias("log_mae"),
        F.sqrt(F.avg(F.col("residual") ** 2)).alias("log_rmse"),
    ).orderBy(*keys)


def add_size_bucket(df: DataFrame, buckets: int) -> DataFrame:
    """size_bucket 1..buckets from approximate fob_usd quantiles of df itself."""
    if buckets < 2:
        raise ValueError(f"size_buckets must be at least 2, got {buckets}")
    probabilities = [i / buckets for i in range(1, buckets)]
    cutoffs = sorted(set(df.approxQuantile("fob_usd", probabilities, QUANTILE_ERROR)))
    splits = [-float("inf"), *cutoffs, float("inf")]
    bucketed = Bucketizer(splits=splits, inputCol="fob_usd", outputCol="_bucket").transform(df)
    return bucketed.withColumn("size_bucket", (F.col("_bucket") + 1).cast("int")).drop("_bucket")


def add_sparse_channel(df: DataFrame, train: DataFrame, keys: Sequence[str],
                       min_train_records: int) -> DataFrame:
    """sparse_channel = channel (keys) has fewer than min_train_records rows in train; unseen counts as 0."""
    counts = train.groupBy(*keys).agg(F.count(F.lit(1)).alias("_train_records"))
    joined = df.join(F.broadcast(counts), on=list(keys), how="left")
    return joined.withColumn(
        "sparse_channel", F.coalesce(F.col("_train_records"), F.lit(0)) < min_train_records
    ).drop("_train_records")


def score_split(split: Split, split_name: str, models: Mapping[str, PipelineModel],
                params: Mapping[str, Any]) -> DataFrame:
    """Both models' predictions on one split, with size_bucket and sparse_channel for grouping."""
    rows = getattr(split, split_name)
    settings = params["evaluation"]
    rows = add_size_bucket(rows, int(settings["size_buckets"]))
    rows = add_sparse_channel(rows, split.train, settings["sparse_channel_keys"],
                              int(settings["sparse_min_train_records"]))
    scored = [predict(models[name], rows, name) for name in MODEL_NAMES]
    return reduce(DataFrame.unionByName, scored)


def write_error_tables(predictions: DataFrame, split_name: str) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    for name, group_cols in ERROR_GROUPS.items():
        path = OUTPUT_DIR / f"errors_{split_name}_{name}.csv"
        error_metrics(predictions, group_cols).toPandas().to_csv(path, index=False)
        print(f"{name} -> {path.relative_to(PROJECT_ROOT)}", flush=True)


def write_predictions(predictions: DataFrame, uri: str) -> None:
    """Overwrite only this split's model=/year= partitions (dynamic partition overwrite)."""
    (predictions.select(*PREDICTION_COLUMNS).withColumn("year", F.col("fech_year"))
     .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
     .option("compression", "zstd").partitionBy("model", "year").parquet(to_s3a(uri)))


def main() -> int:
    """Score the chosen split with both models, write predictions and error tables; return exit code.

    Group tables: overall, fech_month, transport_mode, hs2, size decile of fob_usd, sparse channel.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--split", choices=SPLITS, required=True)
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--event-log-dir", help="retain Spark execution evidence")
    parser.add_argument("--input", help="A's imports_spark Parquet URI; outputs still use CURATED_URI")
    args = parser.parse_args()

    settings = load_settings()
    params = load_params("modeling")
    spark = build_spark("colombia-impo-evaluate", args.master, settings.aws_region,
                        args.event_log_dir, args.driver_memory)
    predictions = None
    try:
        imports = spark.read.parquet(to_s3a(args.input or table_uri(settings, IMPORTS)))
        split = split_by_year(add_model_columns(imports), params)
        models = {name: PipelineModel.load(to_s3a(table_uri(settings, MODEL_TABLES[name])))
                  for name in MODEL_NAMES}
        predictions = score_split(split, args.split, models, params).persist(StorageLevel.MEMORY_AND_DISK)
        if predictions.isEmpty():
            raise ValueError(f"no eligible rows in the {args.split} years; nothing was written")
        write_predictions(predictions, table_uri(settings, PREDICTIONS))
        write_error_tables(predictions, args.split)
    finally:
        if predictions is not None:
            predictions.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
