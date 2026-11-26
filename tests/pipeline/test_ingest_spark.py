"""Unit tests for the PySpark ingest rules (local Spark, no AWS calls)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from colombia_impo.pipeline.ingest_spark import SourceLayout, clean_num, core_columns, parse_layout, read_group


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]").appName("test-ingest")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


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


def test_core_columns_keeps_partition_keys_from_path(spark: SparkSession) -> None:
    assert {"year", "month", "source_file"} <= set(core_columns(
        spark.createDataFrame([], "FECH string, PAISGEN string, PAISPRO string, VIATRANS string, NABAN string, "
                                  "CODLUIN string, LUIN string, CUIDAEXP string, PNK string, VAFODO string, "
                                  "FLETE string")
    ).columns)
