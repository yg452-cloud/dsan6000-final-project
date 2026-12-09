"""Unit tests for the PySpark ingest rules (local Spark, no AWS calls)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from colombia_impo.common.tables import QUALITY_FLAG_COLUMNS
from colombia_impo.pipeline.ingest_spark import (
    SourceLayout, add_quality_flags, clean_num, core_columns, hs2_from_naban, monthly_summary, parse_layout,
    read_group, write_curated, written_months,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("8471300000", "84"),
        ("406904000", "04"),
        (" 0101210000 ", "01"),
        ("8.409.993.000,00", "84"),  # 2023-07 exports NABAN with thousands separators
        ("406.100.000,00", "04"),
        ("", None),
        (" ", None),
        (None, None),
    ],
)
def test_hs2_from_naban_handles_plain_and_formatted_codes(
    spark: SparkSession, raw: str | None, expected: str | None
) -> None:
    df = spark.createDataFrame([(raw,)], "naban string")
    assert df.select(hs2_from_naban(df.naban).alias("hs2")).first().hs2 == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1547,1", 1547.1),
        (" 1.291.500,00 ", 1291500.0),
        ("564.3", 564.3),
        ("1719", 1719.0),
        ("1.79769313486232e+308", None),
        (" -   ", None),
        ("", None),
        ("abc", None),
        ("NaN", None),
        (None, None),
    ],
)
def test_clean_num_parses_all_layouts(spark: SparkSession, raw: str | None, expected: float | None) -> None:
    df = spark.createDataFrame([(raw,)], "x string")
    assert df.select(clean_num(df.x).alias("v")).first().v == expected


def test_parse_layout_normalises_bom_and_quotes() -> None:
    header = '﻿"FECH","PAISGEN","PAISPRO","VIATRANS","NABAN","CODLUIN","LUIN","CUIDAEXP","PNK","VAFODO","FLETE"\r\n'
    layout = parse_layout(header)
    assert layout.delimiter == ","
    assert layout.columns[0] == "FECH"


def test_parse_layout_rejects_missing_fields() -> None:
    with pytest.raises(ValueError, match="Missing columns"):
        parse_layout("FECH;PAISGEN\n")


def test_read_group_cleans_fields_and_drops_malformed_rows(spark: SparkSession, tmp_path: Path) -> None:
    folder = tmp_path / "Impo_2024" / "03_Marzo"
    folder.mkdir(parents=True)
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    good = "2403;23;249;1;8471300000;03;cartagena ;shanghai;1547,1;1.291.500,00;-"
    short_row = "2403;23;249"
    (folder / "Marzo.csv").write_text("\n".join([header, good, short_row]) + "\n", encoding="utf-8")

    layout = SourceLayout(";", tuple(header.split(";")))
    rows = read_group(spark, layout, [str(folder / "Marzo.csv")]).collect()

    assert len(rows) == 1
    row = rows[0]
    assert (row.year, row.month, row.fech_year, row.fech_month) == (2024, "03", 2024, 3)
    assert (row.origin_country, row.hs2, row.entry_name) == ("023", "84", "CARTAGENA")
    assert (row.net_weight_kg, row.fob_usd, row.freight_usd) == (1547.1, 1291500.0, None)
    permissive = read_group(spark, layout, [str(folder / "Marzo.csv")], mode="PERMISSIVE")
    assert {tuple(row) for row in permissive.select("fob_usd", "malformed_csv").collect()} == {
        (1291500.0, False), (None, True)
    }


def test_core_columns_keeps_partition_keys_from_path(spark: SparkSession) -> None:
    assert {"year", "month", "source_file"} <= set(core_columns(
        spark.createDataFrame([], "FECH string, PAISGEN string, PAISPRO string, VIATRANS string, NABAN string, "
                                  "CODLUIN string, LUIN string, CUIDAEXP string, PNK string, VAFODO string, "
                                  "FLETE string")
    ).columns)


def test_quality_flags_cover_nulls_and_the_placeholder_boundary(spark: SparkSession) -> None:
    values = spark.createDataFrame(
        [(1, 10.0, 25.0, 0.04), (13, 10.0, None, None), (None, 0.0, 25.0, 1.0), (12, 4.0, 1.0, 0.041)],
        "fech_month int, net_weight_kg double, fob_usd double, freight_usd double",
    )
    actual = [tuple(row) for row in add_quality_flags(values, 0.04).select(*QUALITY_FLAG_COLUMNS).collect()]
    assert actual == [(False, False, True), (True, True, False), (True, True, False), (False, False, False)]


def test_write_curated_adds_flags_and_replaces_only_the_selected_month(spark: SparkSession, tmp_path: Path) -> None:
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    layout = parse_layout(header)
    sources = []
    for month in ("01_Enero", "02_Febrero"):
        folder = tmp_path / "Impo_2024" / month
        folder.mkdir(parents=True)
        source = folder / "imports.csv"
        source.write_text(f"{header}\n240{month[1]};23;249;1;8471300000;03;Cartagena;Shanghai;10;25;0.04\n", encoding="utf-8")
        sources.append(str(source))

    target = str(tmp_path / "curated")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        write_curated(spark, {layout: sources}, target)
        write_curated(spark, {layout: sources[:1]}, target)
        rows = spark.read.parquet(target).select("month", "flag_placeholder_freight").orderBy("month").collect()
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    assert [tuple(row) for row in rows] == [(1, True), (2, True)]


def test_write_curated_clears_a_month_whose_new_source_is_empty(spark: SparkSession, tmp_path: Path) -> None:
    """February had one record; its CSV is then reduced to the header and ingested again."""
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    layout = parse_layout(header)
    sources = []
    for month in ("01_Enero", "02_Febrero"):
        folder = tmp_path / "Impo_2024" / month
        folder.mkdir(parents=True)
        source = folder / "imports.csv"
        source.write_text(f"{header}\n240{month[1]};23;249;1;8471300000;03;Cartagena;Shanghai;10;25;2\n", encoding="utf-8")
        sources.append(source)

    target = str(tmp_path / "curated")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        write_curated(spark, {layout: [str(s) for s in sources]}, target)
        sources[1].write_text(f"{header}\n", encoding="utf-8")
        write_curated(spark, {layout: [str(sources[1])]}, target)
        counts = spark.read.parquet(target).groupBy("month").count().collect()
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    assert {row.month: row["count"] for row in counts} == {1: 1}
    assert list((tmp_path / "curated/year=2024/month=02").glob("*.parquet"))  # still a scanned month


def write_month_sources(tmp_path: Path, header: str, records: dict[str, int]) -> list[Path]:
    """One CSV per source month folder (e.g. "02_Febrero") with the given number of records."""
    sources = []
    for month, count in records.items():
        folder = tmp_path / "Impo_2024" / month
        folder.mkdir(parents=True, exist_ok=True)
        line = f"240{month[1]};23;249;1;8471300000;03;Cartagena;Shanghai;10;25;2"
        source = folder / "imports.csv"
        source.write_text("\n".join([header, *[line] * count]) + "\n", encoding="utf-8")
        sources.append(source)
    return sources


def test_write_curated_creates_a_partition_for_a_first_month_without_records(
    spark: SparkSession, tmp_path: Path
) -> None:
    """March is ingested for the first time and its CSV has only the header."""
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    january, march = write_month_sources(tmp_path, header, {"01_Enero": 1, "03_Marzo": 0})
    target = str(tmp_path / "curated")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        write_curated(spark, {parse_layout(header): [str(january), str(march)]}, target)
        curated = spark.read.parquet(target)
        counts = {row.month: row["count"] for row in curated.groupBy("month").count().collect()}
        months = written_months(curated)
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    assert counts == {1: 1}
    assert list((tmp_path / "curated/year=2024/month=03").glob("*.parquet"))
    assert months == {(2024, 1), (2024, 3)}


def test_monthly_summary_reports_a_month_emptied_by_a_new_source(spark: SparkSession, tmp_path: Path) -> None:
    """February had records; its CSV is reduced to the header and ingested again."""
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    layout = parse_layout(header)
    january, february = write_month_sources(tmp_path, header, {"01_Enero": 1, "02_Febrero": 2})
    target = str(tmp_path / "curated")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        write_curated(spark, {layout: [str(january), str(february)]}, target)
        february.write_text(f"{header}\n", encoding="utf-8")
        write_curated(spark, {layout: [str(february)]}, target)
        summary = monthly_summary(spark, target, [{"year": "2024", "month": "1"}, {"year": "2024", "month": "2"}])
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    assert [tuple(row) for row in summary.itertuples(index=False)] == [(2024, 1, 1, 25.0), (2024, 2, 0, 0.0)]


def test_monthly_summary_rejects_a_month_that_was_never_written(spark: SparkSession, tmp_path: Path) -> None:
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    [january] = write_month_sources(tmp_path, header, {"01_Enero": 1})
    target = str(tmp_path / "curated")
    write_curated(spark, {parse_layout(header): [str(january)]}, target)
    with pytest.raises(RuntimeError, match=r"\(2024, 2\)"):
        monthly_summary(spark, target, [{"year": "2024", "month": "1"}, {"year": "2024", "month": "2"}])
