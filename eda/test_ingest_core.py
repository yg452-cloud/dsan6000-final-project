"""Unit tests for the numeric parsing and header rules in ingest_core."""

import duckdb
import pytest

from ingest_core import PARSE_MACRO, normalise_header


@pytest.fixture(scope="module")
def con() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute(PARSE_MACRO)
    return connection


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1547,1", 1547.1),  # decimal comma (2017-2024 semicolon files)
        (" 1.291.500,00 ", 1291500.0),  # thousands dots + decimal comma (2025 style)
        ("564.3", 564.3),  # decimal point (comma-delimited files)
        ("1719", 1719.0),
        ("1.79769313486232e+308", None),  # missing-value placeholder
        (" -   ", None),
        ("", None),
        ("abc", None),
    ],
)
def test_clean_num_handles_all_layouts(con: duckdb.DuckDBPyConnection, raw: str, expected: float | None) -> None:
    result = con.execute("SELECT clean_num(?)", [raw]).fetchone()[0]
    assert result == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("﻿FECH", "FECH"), ("ï»¿FECH", "FECH"), (' PBK ', "PBK"), ('"VAFODO"', "VAFODO")],
)
def test_normalise_header_strips_noise(raw: str, expected: str) -> None:
    assert normalise_header(raw) == expected
