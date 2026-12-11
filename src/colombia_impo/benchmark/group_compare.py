"""Product and logistics comparisons with coverage and sparse flags (owner B)."""

from __future__ import annotations

from collections.abc import Sequence
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from colombia_impo.benchmark.metrics import burden_metrics


def group_burden(df: DataFrame, level: Sequence[str], min_records: int) -> DataFrame:
    """Aggregate a nonempty grouping and add FOB coverage and support flags.

    Null category values remain an explicit group, so coverage includes every
    eligible record rather than silently discarding missing category codes.
    """
    keys = list(level)
    if not keys:
        raise ValueError("A comparison level must contain at least one column")
    if min_records < 1:
        raise ValueError("min_records must be positive")
    metrics = burden_metrics(df, keys)
    # Sum the small grouped result instead of launching another raw-data scan.
    total = F.sum("fob_usd").over(Window.partitionBy())
    return metrics.withColumn(
        "fob_share", F.when(total > 0, F.col("fob_usd") / total)
    ).withColumn("is_sparse", F.col("records") < min_records).orderBy(*keys)


def all_group_tables(df: DataFrame, levels: Sequence[Sequence[str]], min_records: int) -> DataFrame:
    """Union configured levels, labeling each with its '+'-joined key names."""
    selected = [list(level) for level in levels]
    if not selected or len({tuple(level) for level in selected}) != len(selected):
        raise ValueError("Provide at least one comparison level, without duplicates")
    frames = [group_burden(df, keys, min_records).withColumn("level", F.lit("+".join(keys)))
              for keys in selected]
    combined = reduce(lambda left, right: left.unionByName(right, allowMissingColumns=True), frames)
    return combined.orderBy("level", *dict.fromkeys(key for keys in selected for key in keys))


def annual_group_tables(imports: DataFrame, levels: Sequence[Sequence[str]],
                        min_records: int) -> DataFrame:
    """Return eligible group metrics by declaration year, without changing pooled tables.

    FOB shares sum to one within each year and level. Support is also annual;
    absent group-years are not manufactured or filled with zero observations.
    """
    from colombia_impo.common.sample import eligible

    selected = [list(level) for level in levels]
    if not selected or len({tuple(level) for level in selected}) != len(selected):
        raise ValueError("Provide at least one comparison level, without duplicates")
    if any(not keys or "fech_year" in keys or len(set(keys)) != len(keys) for keys in selected):
        raise ValueError("Group keys must be nonempty, unique and exclude fech_year")
    if min_records < 1:
        raise ValueError("min_records must be positive")
    sample = eligible(imports)
    frames = []
    for keys in selected:
        metrics = burden_metrics(sample, ["fech_year", *keys])
        annual_fob = F.sum("fob_usd").over(Window.partitionBy("fech_year"))
        frames.append(metrics.withColumn(
            "fob_share", F.when(annual_fob > 0, F.col("fob_usd") / annual_fob)
        ).withColumn("is_sparse", F.col("records") < min_records)
         .withColumn("level", F.lit("+".join(keys))))
    combined = reduce(lambda left, right: left.unionByName(right, allowMissingColumns=True), frames)
    return combined.orderBy("level", "fech_year", *dict.fromkeys(key for keys in selected for key in keys))


def _write_annual_outputs(frame, levels, output, top_n: int, plot: bool) -> None:
    """Save the full annual table and fixed-by-pooled-FOB group selections locally."""
    import pandas as pd

    output.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output / "annual_group_burden.csv", index=False)
    selected_frames = []
    if plot:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt

    years = range(int(frame.fech_year.min()), int(frame.fech_year.max()) + 1)
    for keys in levels:
        name = "+".join(keys)
        rows = frame.loc[frame.level == name]
        totals = rows.groupby(list(keys), dropna=False, as_index=False).agg(
            fob_usd=("fob_usd", "sum"), records=("records", "sum"),
            observed_years=("fech_year", "nunique"),
        )
        totals["pooled_fob_share"] = totals.fob_usd / totals.fob_usd.sum()
        top = totals.sort_values(["fob_usd", *keys], ascending=[False, *([True] * len(keys))]).head(top_n)
        selected_frames.append(top.assign(level=name))
        if not plot:
            continue
        fig, axes = plt.subplots(2, 1, figsize=(10, 7), sharex=True)
        for _, group in top.iterrows():
            match = pd.Series(True, index=rows.index)
            for key in keys:
                match &= rows[key].isna() if pd.isna(group[key]) else rows[key].eq(group[key])
            series = rows.loc[match].set_index("fech_year").reindex(years)
            label = ", ".join(f"{key}={group[key] if pd.notna(group[key]) else 'Missing'}" for key in keys)
            # Sparse burdens are gaps, while observed trade shares remain visible.
            burden = series.overall_burden.where(series.is_sparse.eq(False)) * 100
            axes[0].plot(series.index, burden, marker="o", markersize=3, label=label)
            axes[1].plot(series.index, series.fob_share * 100, marker="o", markersize=3)
        axes[0].set(title=f"Annual comparison: {name}", ylabel="Freight / FOB (%)")
        axes[1].set(xlabel="Declaration year", ylabel="Annual FOB share (%)", xticks=list(years))
        axes[0].legend(frameon=False, fontsize=8)
        for axis in axes:
            axis.grid(axis="y", alpha=0.2)
        fig.text(0.02, 0.015, "Groups fixed by pooled FOB rank; sparse and absent burdens are gaps. Codes retain source definitions.", fontsize=8)
        fig.tight_layout(rect=(0, 0.045, 1, 1))
        fig.savefig(output / f"annual_groups_{name}.png", dpi=180)
        fig.savefig(output / f"annual_groups_{name}.svg")
        plt.close(fig)
    pd.concat(selected_frames, ignore_index=True).to_csv(output / "selected_groups.csv", index=False)


def main() -> int:
    """Run this optional analysis independently; write only new local CSV/figure files."""
    import argparse
    import json
    from pathlib import Path

    from pyspark import StorageLevel
    from colombia_impo.common.config import PROJECT_ROOT, load_settings
    from colombia_impo.common.params import load_params
    from colombia_impo.common.sample import eligible
    from colombia_impo.common.spark_session import build_spark, to_s3a
    from colombia_impo.common.tables import IMPORTS, table_uri

    parser = argparse.ArgumentParser(description="Independent annual group analysis; existing benchmark tables are unchanged")
    parser.add_argument("--input", help="curated imports_spark URI; defaults to CURATED_URI/imports_spark/")
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default="6g")
    parser.add_argument("--event-log-dir", help="retain Spark execution evidence")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "results/annual_groups")
    parser.add_argument("--top-groups", type=int, default=5, help="fixed pooled-FOB selection per level, used only for presentation")
    parser.add_argument("--plot", action="store_true", help="also save PNG/SVG plots of selected groups")
    args = parser.parse_args()
    if args.top_groups < 1:
        parser.error("--top-groups must be positive")
    # Reserve the old output folders: a typo must not overwrite a dashboard input.
    output = args.output_dir.resolve()
    protected = [(PROJECT_ROOT / "results" / name).resolve() for name in ("benchmark", "pipeline", "modeling", "review", "incremental")]
    if any(output == root or root in output.parents for root in protected):
        parser.error("Use a separate analysis output directory, outside existing result folders")
    settings, params = load_settings(), load_params("benchmark")
    levels = [list(keys) for keys in params["group_levels"]]
    input_uri = args.input or table_uri(settings, IMPORTS)
    spark = build_spark("colombia-impo-annual-groups", args.master, settings.aws_region,
                        args.event_log_dir, args.driver_memory)
    sample = None
    try:
        columns = list(dict.fromkeys(["fech_year", "fech_month", "fob_usd", "freight_usd", "net_weight_kg",
                                      *(key for keys in levels for key in keys)]))
        sample = eligible(spark.read.parquet(to_s3a(input_uri)).select(*columns)).persist(StorageLevel.MEMORY_AND_DISK)
        records = sample.count()
        if records == 0:
            raise ValueError("No eligible records; annual analysis outputs were not written")
        result = annual_group_tables(sample, levels, int(params["min_group_records"])).toPandas()
        _write_annual_outputs(result, levels, output, args.top_groups, args.plot)
        metadata = dict(input_uri=input_uri, application_id=spark.sparkContext.applicationId,
                        eligible_records=records, result_rows=len(result),
                        years=sorted(int(year) for year in result.fech_year.unique()),
                        group_levels=levels, min_annual_records=int(params["min_group_records"]),
                        top_groups=args.top_groups, selection="pooled FOB over the eligible study period",
                        median_method="percentile_approx(0.5, 10000)",
                        writes_existing_tables=False)
        (output / "run_summary.json").write_text(json.dumps(metadata, indent=2) + "\n")
        print(f"Annual group analysis -> {output}; {records:,} eligible records, {len(result):,} group-year rows")
    finally:
        if sample is not None:
            sample.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
